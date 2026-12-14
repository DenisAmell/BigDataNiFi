-- =====================================================================
-- Проверка качества данных после загрузки (шаг 12 задания).
-- Запуск:  docker exec -i bdn_postgres psql -U postgres -d petshop < checks/checks.sql
-- =====================================================================

\echo '1. Полнота и контрольные суммы (эталон по исходным CSV). Ожидается: везде OK'
WITH actual AS (
    SELECT count(*)::numeric AS rows, count(DISTINCT source_file)::numeric AS files,
           sum(sale_quantity)::numeric AS quantity, sum(sale_total_price) AS revenue
    FROM mock_data
)
SELECT name, expected, actual, CASE WHEN expected = actual THEN 'OK' ELSE 'ОШИБКА' END AS status
FROM actual, LATERAL (VALUES
    ('строк',                    10000::numeric, rows),
    ('файлов',                   10,             files),
    ('sum(sale_quantity)',       54623,          quantity),
    ('sum(sale_total_price)',    2529852.12,     revenue)
) AS c (name, expected, actual);

\echo '2. Строк по файлам (ожидается по 1000, id 1..1000)'
SELECT source_file, count(*) AS rows, min(id) AS min_id, max(id) AS max_id
FROM mock_data
GROUP BY source_file
ORDER BY source_file;

\echo '3. Ошибки данных. Ожидается 0 во всех строках'
SELECT 'дубли строк источника (source_file, id)' AS check_name,
       count(*) - count(DISTINCT (source_file, id)) AS violations FROM mock_data
UNION ALL SELECT 'полные дубли содержимого под разными id',
       count(*) - count(DISTINCT md5((to_jsonb(m) - 'source_file' - 'id' - 'loaded_at')::text)) FROM mock_data m
UNION ALL SELECT 'количество в заказе <= 0',     count(*) FROM mock_data WHERE sale_quantity <= 0
UNION ALL SELECT 'сумма заказа <= 0',            count(*) FROM mock_data WHERE sale_total_price <= 0
UNION ALL SELECT 'цена товара <= 0 или пустая',  count(*) FROM mock_data WHERE product_price <= 0 OR product_price IS NULL
UNION ALL SELECT 'рейтинг вне 0..5 или пустой',  count(*) FROM mock_data WHERE product_rating NOT BETWEEN 0 AND 5 OR product_rating IS NULL
UNION ALL SELECT 'отзывов < 0 или пусто',        count(*) FROM mock_data WHERE product_reviews < 0 OR product_reviews IS NULL
UNION ALL SELECT 'дата продажи в будущем',       count(*) FROM mock_data WHERE sale_date > current_date
UNION ALL SELECT 'срок годности раньше выпуска', count(*) FROM mock_data WHERE product_expiry_date < product_release_date
UNION ALL SELECT 'email без @',                  count(*) FROM mock_data WHERE position('@' IN customer_email) = 0
UNION ALL SELECT 'нечитаемые символы (U+FFFD)',  count(*) FROM mock_data m WHERE position(U&'\FFFD' IN m::text) > 0
UNION ALL SELECT 'пустая страна клиента/магазина/поставщика', count(*) FROM mock_data
          WHERE coalesce(customer_country, '') = '' OR coalesce(store_country, '') = '' OR coalesce(supplier_country, '') = '';

\echo '4. Особенности исходных данных (информация, не ошибки загрузки)'
SELECT 'sale_total_price <> product_price * sale_quantity' AS feature,
       count(*) FILTER (WHERE sale_total_price <> product_price * sale_quantity) AS rows, count(*) AS total FROM mock_data
UNION ALL SELECT 'пустой customer_postal_code', count(*) FILTER (WHERE customer_postal_code IS NULL), count(*) FROM mock_data
UNION ALL SELECT 'пустой seller_postal_code',   count(*) FILTER (WHERE seller_postal_code IS NULL), count(*) FROM mock_data
UNION ALL SELECT 'пустой store_state',          count(*) FILTER (WHERE store_state IS NULL), count(*) FROM mock_data
UNION ALL SELECT 'срок годности раньше даты продажи', count(*) FILTER (WHERE product_expiry_date < sale_date), count(*) FROM mock_data
UNION ALL SELECT 'выпущен позже даты продажи',  count(*) FILTER (WHERE product_release_date > sale_date), count(*) FROM mock_data;

\echo '5. Отчёты сходятся с mock_data. Ожидается: везде OK'
WITH total AS (SELECT sum(sale_total_price) AS revenue, count(DISTINCT customer_email) AS customers, count(*) AS n FROM mock_data)
SELECT name, value, expected, CASE WHEN value = expected THEN 'OK' ELSE 'ОШИБКА' END AS status
FROM total, LATERAL (VALUES
    ('выручка: product_stats',                  (SELECT sum(revenue) FROM product_stats),                       revenue),
    ('выручка: по категориям',                  (SELECT sum(revenue) FROM report_product_revenue_by_category),  revenue),
    ('выручка: по клиентам',                    (SELECT sum(total_spent) FROM report_customer_avg_check),       revenue),
    ('выручка: по странам клиентов',            (SELECT sum(revenue) FROM report_customer_by_country),          revenue),
    ('клиентов: по странам',                    (SELECT sum(customers_count) FROM report_customer_by_country),  customers::numeric),
    ('выручка: по месяцам',                     (SELECT sum(revenue) FROM report_time_monthly),                 revenue),
    ('выручка: по годам',                       (SELECT sum(revenue) FROM report_time_yearly),                  revenue),
    ('выручка: по кварталам',                   (SELECT sum(revenue) FROM report_time_period_comparison WHERE period_type = 'quarter'), revenue),
    ('выручка: по магазинам',                   (SELECT sum(revenue) FROM report_store_avg_check),              revenue),
    ('выручка: по городам магазинов',           (SELECT sum(revenue) FROM report_store_by_city),                revenue),
    ('выручка: по странам магазинов',           (SELECT sum(revenue) FROM report_store_by_country),             revenue),
    ('выручка: по странам поставщиков',         (SELECT sum(revenue) FROM report_supplier_by_country),          revenue),
    ('товаров: по поставщикам',                 (SELECT sum(products_count) FROM report_supplier_avg_price),    n::numeric),
    ('строк: по рейтингу',                      (SELECT sum(orders_count) FROM report_quality_sales_by_rating), n::numeric)
) AS c (name, value, expected);

\echo '6. Как шёл streaming: загрузка строк по секундам (первые 10 секунд)'
SELECT date_trunc('second', loaded_at) AS second, count(*) AS rows_loaded
FROM mock_data
GROUP BY 1
ORDER BY 1
LIMIT 10;

\echo '7. Сообщения, не попавшие в mock_data (dead letter). Ожидается 0 строк'
SELECT kafka_topic, kafka_partition, kafka_offset, left(error, 120) AS error, left(payload, 80) AS payload, failed_at
FROM mock_data_errors
ORDER BY failed_at;
