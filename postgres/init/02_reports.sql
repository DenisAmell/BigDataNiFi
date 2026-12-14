-- =====================================================================
-- Отчёты: SQL view поверх mock_data. View считаются на лету, поэтому отчёты
-- (и Metabase) сразу видят новые данные, которые NiFi пишет потоком.
--
-- Скрипт выполняется при первом старте контейнера postgres; его можно
-- выполнять повторно:
--   docker exec -i bdn_postgres psql -U postgres -d petshop < postgres/init/02_reports.sql
--
-- Что считается одной сущностью. Email магазинов, поставщиков и клиентов
-- уникален в каждой из 10 000 строк, поэтому группировка по нему вырождается
-- в отдельные продажи. Используются ключи:
--   продукт    product_name + product_category + product_brand   (3233)
--   магазин    store_name                                        (383)
--   поставщик  supplier_name                                     (383)
--   клиент     customer_email                                    (10 000)
-- Выручка = sum(sale_total_price), заказ = одна строка mock_data.
-- =====================================================================

-- ---------------------------------------------------------------------
-- Вспомогательный view: показатели продукта (используется витринами 1 и 6)
-- product_rating и product_reviews относятся к конкретной строке (варианту
-- товара), поэтому рейтинг усредняется, а отзывы суммируются.
-- ---------------------------------------------------------------------
CREATE OR REPLACE VIEW product_stats AS
SELECT product_name,
       product_category,
       product_brand,
       product_name || ' / ' || product_category || ' / ' || product_brand AS product,
       count(*)                          AS orders_count,
       sum(sale_quantity)                AS total_quantity,
       sum(sale_total_price)             AS revenue,
       round(avg(product_rating), 2)     AS avg_rating,
       sum(product_reviews)              AS reviews_count
FROM mock_data
GROUP BY product_name, product_category, product_brand;

-- =====================================================================
-- 1. Витрина продаж по продуктам
-- =====================================================================

-- 1.1 Топ-10 самых продаваемых продуктов (по количеству единиц)
CREATE OR REPLACE VIEW report_product_top10 AS
SELECT row_number() OVER w AS rank,
       product, product_name, product_category, product_brand,
       total_quantity, orders_count, revenue
FROM product_stats
WINDOW w AS (ORDER BY total_quantity DESC, revenue DESC, product)
ORDER BY rank
LIMIT 10;

-- 1.2 Общая выручка по категориям продуктов
CREATE OR REPLACE VIEW report_product_revenue_by_category AS
SELECT product_category,
       count(*)              AS orders_count,
       sum(sale_quantity)    AS total_quantity,
       sum(sale_total_price) AS revenue,
       round(100 * sum(sale_total_price) / sum(sum(sale_total_price)) OVER (), 2) AS revenue_share_pct
FROM mock_data
GROUP BY product_category
ORDER BY revenue DESC;

-- 1.3 Средний рейтинг и количество отзывов для каждого продукта
CREATE OR REPLACE VIEW report_product_ratings AS
SELECT product, product_name, product_category, product_brand,
       avg_rating, reviews_count, orders_count
FROM product_stats
ORDER BY product;

-- =====================================================================
-- 2. Витрина продаж по клиентам
-- =====================================================================

-- 2.1 Топ-10 клиентов с наибольшей общей суммой покупок
CREATE OR REPLACE VIEW report_customer_top10 AS
SELECT row_number() OVER w AS rank,
       customer_email,
       customer, customer_country, orders_count, total_spent
FROM (
    SELECT customer_email,
           min(customer_first_name || ' ' || customer_last_name) AS customer,
           min(customer_country)                                 AS customer_country,
           count(*)                                              AS orders_count,
           sum(sale_total_price)                                 AS total_spent
    FROM mock_data
    GROUP BY customer_email
) c
WINDOW w AS (ORDER BY total_spent DESC, customer_email)
ORDER BY rank
LIMIT 10;

-- 2.2 Распределение клиентов по странам
CREATE OR REPLACE VIEW report_customer_by_country AS
SELECT customer_country,
       count(DISTINCT customer_email) AS customers_count,
       round(100.0 * count(DISTINCT customer_email)
             / (SELECT count(DISTINCT customer_email) FROM mock_data), 2) AS customers_share_pct,
       sum(sale_total_price)          AS revenue
FROM mock_data
GROUP BY customer_country
ORDER BY customers_count DESC, customer_country;

-- 2.3 Средний чек для каждого клиента
CREATE OR REPLACE VIEW report_customer_avg_check AS
SELECT customer_email,
       min(customer_first_name || ' ' || customer_last_name) AS customer,
       min(customer_country)                                 AS customer_country,
       count(*)                                              AS orders_count,
       sum(sale_total_price)                                 AS total_spent,
       round(avg(sale_total_price), 2)                       AS avg_check
FROM mock_data
GROUP BY customer_email
ORDER BY avg_check DESC, customer_email;

-- =====================================================================
-- 3. Витрина продаж по времени
-- =====================================================================

-- 3.1 Месячный тренд продаж (с накопительным итогом с начала года)
CREATE OR REPLACE VIEW report_time_monthly AS
SELECT date_trunc('month', sale_date)::date AS month,
       count(*)              AS orders_count,
       sum(sale_quantity)    AS total_quantity,
       sum(sale_total_price) AS revenue,
       sum(sum(sale_total_price)) OVER (
           PARTITION BY date_trunc('year', date_trunc('month', sale_date))
           ORDER BY date_trunc('month', sale_date)) AS revenue_ytd
FROM mock_data
GROUP BY date_trunc('month', sale_date)
ORDER BY month;

-- 3.1 Годовой тренд продаж
CREATE OR REPLACE VIEW report_time_yearly AS
SELECT extract(year FROM sale_date)::int AS year,
       count(*)              AS orders_count,
       sum(sale_quantity)    AS total_quantity,
       sum(sale_total_price) AS revenue,
       round(avg(sale_total_price), 2) AS avg_order_value
FROM mock_data
GROUP BY extract(year FROM sale_date)
ORDER BY year;

-- 3.2 Сравнение выручки за разные периоды: месяц, квартал, год к предыдущему периоду
CREATE OR REPLACE VIEW report_time_period_comparison AS
WITH periods AS (
    SELECT p.period_type,
           date_trunc(p.period_type, m.sale_date)::date AS period_start,
           sum(m.sale_total_price)                      AS revenue
    FROM mock_data m
    CROSS JOIN (VALUES ('month'), ('quarter'), ('year')) AS p (period_type)
    GROUP BY p.period_type, date_trunc(p.period_type, m.sale_date)
), compared AS (
    SELECT *,
           lag(revenue) OVER (PARTITION BY period_type ORDER BY period_start) AS prev_revenue
    FROM periods
)
SELECT period_type,
       period_start,
       CASE period_type
           WHEN 'month'   THEN to_char(period_start, 'YYYY-MM')
           WHEN 'quarter' THEN to_char(period_start, 'YYYY "Q"Q')
           ELSE to_char(period_start, 'YYYY')
       END AS period,
       revenue,
       prev_revenue,
       revenue - prev_revenue AS change_abs,
       round(100 * (revenue - prev_revenue) / prev_revenue, 2) AS change_pct
FROM compared
ORDER BY period_type, period_start;

-- 3.3 Средний размер заказа по месяцам (в деньгах и в единицах товара)
CREATE OR REPLACE VIEW report_time_avg_order_by_month AS
SELECT date_trunc('month', sale_date)::date AS month,
       round(avg(sale_total_price), 2)      AS avg_order_value,
       round(avg(sale_quantity), 2)         AS avg_items_per_order
FROM mock_data
GROUP BY date_trunc('month', sale_date)
ORDER BY month;

-- =====================================================================
-- 4. Витрина продаж по магазинам
-- =====================================================================

-- 4.1 Топ-5 магазинов с наибольшей выручкой
CREATE OR REPLACE VIEW report_store_top5 AS
SELECT row_number() OVER w AS rank,
       store_name, orders_count, revenue
FROM (
    SELECT store_name, count(*) AS orders_count, sum(sale_total_price) AS revenue
    FROM mock_data
    GROUP BY store_name
) s
WINDOW w AS (ORDER BY revenue DESC, store_name)
ORDER BY rank
LIMIT 5;

-- 4.2 Распределение продаж по городам
CREATE OR REPLACE VIEW report_store_by_city AS
SELECT store_country, store_city,
       count(*)              AS orders_count,
       sum(sale_quantity)    AS total_quantity,
       sum(sale_total_price) AS revenue
FROM mock_data
GROUP BY store_country, store_city
ORDER BY revenue DESC, store_country, store_city;

-- 4.2 Распределение продаж по странам
CREATE OR REPLACE VIEW report_store_by_country AS
SELECT store_country,
       count(*)              AS orders_count,
       sum(sale_quantity)    AS total_quantity,
       sum(sale_total_price) AS revenue,
       round(100 * sum(sale_total_price) / sum(sum(sale_total_price)) OVER (), 2) AS revenue_share_pct
FROM mock_data
GROUP BY store_country
ORDER BY revenue DESC, store_country;

-- 4.3 Средний чек для каждого магазина
CREATE OR REPLACE VIEW report_store_avg_check AS
SELECT store_name,
       count(*)                        AS orders_count,
       sum(sale_total_price)           AS revenue,
       round(avg(sale_total_price), 2) AS avg_check
FROM mock_data
GROUP BY store_name
ORDER BY avg_check DESC, store_name;

-- =====================================================================
-- 5. Витрина продаж по поставщикам
-- =====================================================================

-- 5.1 Топ-5 поставщиков с наибольшей выручкой
CREATE OR REPLACE VIEW report_supplier_top5 AS
SELECT row_number() OVER w AS rank,
       supplier_name, orders_count, revenue
FROM (
    SELECT supplier_name, count(*) AS orders_count, sum(sale_total_price) AS revenue
    FROM mock_data
    GROUP BY supplier_name
) s
WINDOW w AS (ORDER BY revenue DESC, supplier_name)
ORDER BY rank
LIMIT 5;

-- 5.2 Средняя цена товаров от каждого поставщика
CREATE OR REPLACE VIEW report_supplier_avg_price AS
SELECT supplier_name,
       count(*)                     AS products_count,
       round(avg(product_price), 2) AS avg_product_price,
       min(product_price)           AS min_product_price,
       max(product_price)           AS max_product_price
FROM mock_data
GROUP BY supplier_name
ORDER BY avg_product_price DESC, supplier_name;

-- 5.3 Распределение продаж по странам поставщиков
CREATE OR REPLACE VIEW report_supplier_by_country AS
SELECT supplier_country,
       count(*)              AS orders_count,
       sum(sale_quantity)    AS total_quantity,
       sum(sale_total_price) AS revenue,
       round(100 * sum(sale_total_price) / sum(sum(sale_total_price)) OVER (), 2) AS revenue_share_pct
FROM mock_data
GROUP BY supplier_country
ORDER BY revenue DESC, supplier_country;

-- =====================================================================
-- 6. Витрина качества продукции
-- =====================================================================

-- 6.1 Продукты с наивысшим рейтингом (при равном рейтинге — с большим числом отзывов)
CREATE OR REPLACE VIEW report_quality_best_rated AS
SELECT row_number() OVER w AS rank,
       product, avg_rating, reviews_count, orders_count
FROM product_stats
WHERE avg_rating IS NOT NULL
WINDOW w AS (ORDER BY avg_rating DESC, reviews_count DESC NULLS LAST, product)
ORDER BY rank
LIMIT 10;

-- 6.1 Продукты с наименьшим рейтингом (при равном рейтинге — с большим числом отзывов)
CREATE OR REPLACE VIEW report_quality_worst_rated AS
SELECT row_number() OVER w AS rank,
       product, avg_rating, reviews_count, orders_count
FROM product_stats
WHERE avg_rating IS NOT NULL
WINDOW w AS (ORDER BY avg_rating, reviews_count DESC NULLS LAST, product)
ORDER BY rank
LIMIT 10;

-- 6.2 Корреляция между рейтингом и объёмом продаж (коэффициент Пирсона, -1..1)
CREATE OR REPLACE VIEW report_quality_rating_sales_correlation AS
SELECT 'Рейтинг и количество в заказе (по строкам)' AS metric,
       round(corr(product_rating, sale_quantity)::numeric, 4) AS correlation,
       count(*) AS points
FROM mock_data
UNION ALL
SELECT 'Рейтинг и сумма заказа (по строкам)',
       round(corr(product_rating, sale_total_price)::numeric, 4), count(*)
FROM mock_data
UNION ALL
SELECT 'Средний рейтинг и продано единиц (по продуктам)',
       round(corr(avg_rating, total_quantity)::numeric, 4), count(*)
FROM product_stats
UNION ALL
SELECT 'Средний рейтинг и выручка (по продуктам)',
       round(corr(avg_rating, revenue)::numeric, 4), count(*)
FROM product_stats;

-- 6.2 То же наглядно: продажи по значениям рейтинга
CREATE OR REPLACE VIEW report_quality_sales_by_rating AS
SELECT product_rating,
       count(*)                        AS orders_count,
       sum(sale_quantity)              AS total_quantity,
       round(avg(sale_quantity), 2)    AS avg_quantity,
       round(avg(sale_total_price), 2) AS avg_order_value
FROM mock_data
WHERE product_rating IS NOT NULL
GROUP BY product_rating
ORDER BY product_rating;

-- 6.3 Продукты с наибольшим количеством отзывов
CREATE OR REPLACE VIEW report_quality_most_reviewed AS
SELECT row_number() OVER w AS rank,
       product, reviews_count, avg_rating, orders_count
FROM product_stats
WHERE reviews_count IS NOT NULL
WINDOW w AS (ORDER BY reviews_count DESC, avg_rating DESC NULLS LAST, product)
ORDER BY rank
LIMIT 10;
