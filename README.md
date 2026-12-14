# BigDataNiFi
Анализ больших данных - лабораторная работа №5 - Low-code с помощью NiFi и визуализация данных в Metabase

Ещё один популярный ETL-фреймворк с low-code парадигмой Apache NiFi. Apache NiFi - low-code фреймворк, который предлагает без написания кода (или с минимальным кодом) описать pipeline обработки данных.

Что необходимо сделать? 

Необходимо реализовать потоковую обработку данных с помощью NiFi, который читает топик Kafka, пишет данные в режиме streaming в PostgreSQL. Данные в Kafka-топиках хранятся в формате json. Данные в топик kafka нужно отправлять самостоятельно, эмулируя источник данных. Построить с помощью SQL отчеты и визуализировать их в Metabase.

Какие данные отправляются в Kafka?
 - Каждое сообщение в Kafka-топике - это строчка из csv файлов, преобразованная в формат json.

Какие данные отправляются в PostgreSQL?
 - Данные без агрегаций

Какие отчеты надо создать?
1. Витрина продаж по продуктам
Цель: Анализ выручки, количества продаж и популярности продуктов.
 - Топ-10 самых продаваемых продуктов.
 - Общая выручка по категориям продуктов.
 - Средний рейтинг и количество отзывов для каждого продукта.
2. Витрина продаж по клиентам
Цель: Анализ покупательского поведения и сегментация клиентов.
 - Топ-10 клиентов с наибольшей общей суммой покупок.
 - Распределение клиентов по странам.
 - Средний чек для каждого клиента.
3. Витрина продаж по времени
Цель: Анализ сезонности и трендов продаж.
 - Месячные и годовые тренды продаж.
 - Сравнение выручки за разные периоды.
 - Средний размер заказа по месяцам.
4. Витрина продаж по магазинам
Цель: Анализ эффективности магазинов.
 - Топ-5 магазинов с наибольшей выручкой.
 - Распределение продаж по городам и странам.
 - Средний чек для каждого магазина.
5. Витрина продаж по поставщикам
Цель: Анализ эффективности поставщиков.
 - Топ-5 поставщиков с наибольшей выручкой.
 - Средняя цена товаров от каждого поставщика.
 - Распределение продаж по странам поставщиков.
6. Витрина качества продукции
Цель: Анализ отзывов и рейтингов товаров.
 - Продукты с наивысшим и наименьшим рейтингом.
 - Корреляция между рейтингом и объемом продаж.
 - Продукты с наибольшим количеством отзывов.

![Лабораторная работа №5](https://github.com/user-attachments/assets/94bde719-9082-43b3-9925-0774166e7bd8)


Алгоритм:

1. Клонируете к себе этот репозиторий.
2. Устанавливаете инструмент для работы с запросами SQL (рекомендую DBeaver).
3. Устанавливаете базу данных PostgreSQL (рекомендую установку через docker).
4. Устанавливаете Apache Kafka (рекомендую установку через Docker).
5. Устанавливаете Apache NiFi (рекомендую установку через Docker).
6. Устанавливаете Metabase (рекомендую установку через Docker).
7. Скачиваете файлы с исходными данными mock_data( * ).csv, где ( * ) номера файлов. Всего 10 файлов, каждый по 1000 строк.
8. Реализуете приложение (можно с помощью NiFi), которое каждую строчку из исходных csv-файлов преобразует в json и отправляет в виде сообщения в Kafka-топик.
9. Реализуете приложение на NiFi, которое читает Kafka-топик и сохраняет в PostgreSQL в режиме streaming.
10. Реализуете SQL-скрипты в PostgreSQL для реализации отчетов.
11. Визуализируете данные PostgreSQL в Metabase.
12. Проверяете качество данных.

Что должно быть результатом работы?

1. Репозиторий, в котором есть исходные данные mock_data().csv, где () номера файлов. Всего 10 файлов, каждый по 1000 строк.
2. Файл docker-compose.yml с установкой PostgreSQL, NiFi, Kafka, Metabase и запуском приложения, которое из файлов mock_data(*).csv создает сообщения json в Kafka.
3. Инструкция, как запускать NiFi-приложение и приложение для отправки данных в Kafka для проверки лабораторной работы.
4. Инструкция, как визуализировать данные в Metabase
5. Решение на NiFi.
6. Код SQL для формирования отчетов.

---

# Решение

## Архитектура

```
 исходные данные/MOCK_DATA*.csv
            │  producer (Python, confluent-kafka): строка CSV -> JSON
            ▼
 Kafka topic `mock_data` (3 партиции, KRaft, без ZooKeeper)
            │  NiFi 2.6: ConsumeKafka -> PutDatabaseRecord (UPSERT)
            ▼
 PostgreSQL `petshop`: таблица mock_data (без агрегаций) ── view report_* (SQL-отчёты)
            │
            ▼
 Metabase: 6 дашбордов, 28 карточек
```

| Что требуется | Где лежит |
|---|---|
| Исходные данные | `исходные данные/MOCK_DATA*.csv` |
| `docker-compose.yml` | PostgreSQL, Kafka, NiFi, Metabase, producer и одноразовые `*-init` контейнеры |
| Решение на NiFi | `nifi/flow/kafka_to_postgres.json` (поток), `nifi/init/setup_nifi.py` (автоимпорт) |
| Приложение для Kafka | `producer/producer.py` |
| SQL отчётов | `postgres/init/02_reports.sql` |
| Таблицы | `postgres/init/01_mock_data.sql` |
| Дашборды Metabase | `metabase/init/setup_metabase.py` |
| Проверка качества данных | `checks/checks.sql` |

## Запуск

Нужен только Docker (Docker Desktop) с Docker Compose v2.

### Всё одной командой

```bash
docker compose up -d --build
```

Что произойдёт:

1. стартуют `postgres` (создаются таблицы и view), `kafka`, `nifi`, `metabase`;
2. `kafka-init` создаёт топик `mock_data`;
3. `nifi-init` импортирует поток в NiFi, задаёт параметры и запускает его;
4. `producer` отправляет 10 000 JSON-сообщений (пауза 5 мс, около минуты) и завершается;
5. `metabase-init` создаёт администратора, подключение к PostgreSQL и дашборды.

Первый запуск дольше: скачиваются образы.

| Сервис | Адрес | Логин / пароль | Переменная порта |
|---|---|---|---|
| NiFi | https://localhost:8443/nifi | `admin` / `BigDataNiFiLab5` | `NIFI_PORT` |
| Metabase | http://localhost:3000 | `admin@example.com` / `BigDataLab5` | `METABASE_PORT` |
| PostgreSQL, БД `petshop` | `localhost:5436` | `postgres` / `postgres` | `POSTGRES_PORT` |
| Kafka (с хоста) | `localhost:9095` | — | `KAFKA_EXTERNAL_PORT` |

Пароли учебные, для локального стенда. У NiFi самоподписанный сертификат, поэтому браузер покажет
предупреждение: «Дополнительно» → «Перейти на сайт».

Статус контейнеров и логи:

```bash
docker compose ps -a
```

```bash
docker logs bdn_nifi_init
```

```bash
docker logs bdn_producer
```

```bash
docker logs bdn_metabase_init
```

### Пошагово

1. Инфраструктура:

   ```bash
   docker compose up -d --build postgres kafka kafka-init nifi metabase
   ```

2. NiFi-приложение:

   ```bash
   docker compose up nifi-init
   ```

3. Приложение, которое отправляет данные в Kafka. Можно запускать повторно, дублей не появится:

   ```bash
   docker compose run --rm producer
   ```

   Без паузы между сообщениями:

   ```bash
   docker compose run --rm -e SEND_DELAY_MS=0 producer
   ```

4. Дашборды:

   ```bash
   docker compose up metabase-init
   ```

Порядок шагов 2 и 3 не важен: при первом запуске NiFi читает топик с начала.

### NiFi вручную (без nifi-init)

1. Откройте https://localhost:8443/nifi и войдите.
2. Перетащите на холст **Process Group**, нажмите значок загрузки в поле имени и выберите
   `nifi/flow/kafka_to_postgres.json`.
3. Правый клик по группе → **Parameters** → у `jdbc.password` задайте `postgres`
   (пароль в файл потока не выгружается), остальные параметры уже заполнены.
4. Правый клик по группе → **Controller Services** → включите `Kafka`, `PostgreSQL`, `JSON сообщения`.
5. Правый клик по группе → **Start**.

## Поток NiFi

```
Читать сообщения из Kafka (ConsumeKafka)
      │ одно сообщение = один FlowFile
      ▼
Записать в mock_data (PutDatabaseRecord, UPSERT) ◄────────────┐
      │ failure                                               │ сбой соединения: повтор
      ▼                                                       │
PostgreSQL недоступен? (RouteOnAttribute) ────────────────────┘
      │ ошибка в данных
      ▼
Взять текст сообщения (ExtractText) -> Подготовить параметры INSERT (UpdateAttribute)
      -> Записать в mock_data_errors (PutSQL)
```

* **Типы.** JSON читается по явной схеме: числа, `decimal`, даты `M/d/yyyy`.
* **Без дублей.** `id` повторяется (1..1000) в каждом файле, поэтому producer добавляет поле `source_file`,
  а ключ таблицы — `(source_file, id)`. Запись через `INSERT ... ON CONFLICT DO UPDATE`.
* **Битые сообщения** не останавливают поток: текст, причина и адрес сообщения (топик, партиция, offset)
  пишутся в `mock_data_errors`. Пустые сообщения (пустое тело, `[]`, `null`) записей не содержат и пропускаются.
* **Сбои.** Если недоступен PostgreSQL, сообщения ждут в очереди NiFi и записываются после его возвращения.
  Очереди и поток хранятся в volume, а прочитанные offset'ы — в Kafka.

## Отчёты

Выручка — `sum(sale_total_price)`. Email клиентов, магазинов и поставщиков уникален в каждой строке,
поэтому группировка по нему свелась бы к отдельным продажам. Ключи группировки:
магазин — `store_name` (383), поставщик — `supplier_name` (383),
продукт — `product_name + product_category + product_brand` (3233), клиент — `customer_email` (10 000).

| Витрина | Отчёт | View |
|---|---|---|
| 1. Продукты | Топ-10 самых продаваемых | `report_product_top10` |
| | Выручка по категориям | `report_product_revenue_by_category` |
| | Средний рейтинг и отзывы | `report_product_ratings` |
| 2. Клиенты | Топ-10 по сумме покупок | `report_customer_top10` |
| | Распределение по странам | `report_customer_by_country` |
| | Средний чек | `report_customer_avg_check` |
| 3. Время | Месячные и годовые тренды | `report_time_monthly`, `report_time_yearly` |
| | Сравнение выручки за периоды | `report_time_period_comparison` |
| | Средний размер заказа по месяцам | `report_time_avg_order_by_month` |
| 4. Магазины | Топ-5 по выручке | `report_store_top5` |
| | Продажи по городам и странам | `report_store_by_city`, `report_store_by_country` |
| | Средний чек | `report_store_avg_check` |
| 5. Поставщики | Топ-5 по выручке | `report_supplier_top5` |
| | Средняя цена товаров | `report_supplier_avg_price` |
| | Продажи по странам поставщиков | `report_supplier_by_country` |
| 6. Качество | Наивысший и наименьший рейтинг | `report_quality_best_rated`, `report_quality_worst_rated` |
| | Корреляция рейтинга и продаж | `report_quality_rating_sales_correlation`, `report_quality_sales_by_rating` |
| | Больше всего отзывов | `report_quality_most_reviewed` |

Особенности данных: все продажи относятся к 2021 году, поэтому в годовом тренде одна строка; у каждого
клиента одна покупка; корреляция рейтинга и продаж практически нулевая (|r| < 0,01).

## Визуализация в Metabase

Автоматически: после `docker compose up` откройте http://localhost:3000, войдите и зайдите в коллекцию
**Лабораторная №5**. В ней 6 дашбордов, по одному на витрину.

Вручную, на примере нового графика (названия пунктов зависят от языка интерфейса):

1. Шестерёнка → **Admin settings** → **Databases** → **Add database**: PostgreSQL, host `postgres`, port `5432`,
   database `petshop`, пользователь и пароль `postgres`. Если запускался `metabase-init`, подключение
   `Petshop (PostgreSQL)` уже есть.
2. **New** → **SQL query**, выберите базу и введите запрос к view, например:

   ```sql
   SELECT store_name, revenue FROM report_store_top5 ORDER BY rank;
   ```

3. Запустите запрос, нажмите **Visualization**, выберите тип (например, **Row**), проверьте оси, сохраните вопрос.
4. **New** → **Dashboard** → добавьте сохранённые вопросы и сохраните.

View считаются на лету: чтобы увидеть новые данные, достаточно обновить дашборд.

## Проверка результата

```bash
docker exec -i bdn_postgres psql -U postgres -d petshop < checks/checks.sql
```

PowerShell:

```powershell
$OutputEncoding = [Console]::OutputEncoding = [Text.UTF8Encoding]::new($false); Get-Content -Encoding utf8 checks/checks.sql | docker exec -i bdn_postgres psql -U postgres -d petshop
```

Или откройте `checks/checks.sql` в DBeaver (подключение `localhost:5436`), удалив строки `\echo`.

Ожидается: 10 000 строк, по 1000 на файл; `sum(sale_quantity) = 54623`, `sum(sale_total_price) = 2529852.12`
(как в исходных CSV); 0 нарушений в разделе 3; везде `OK` в разделах 1 и 5; пустая `mock_data_errors`.

Особенности источника: `sale_total_price` ни в одной строке не равна `product_price * sale_quantity`,
а в 1145 строках дата выпуска товара позже даты продажи. Данные загружены как есть.

### Что проверено

* чистый запуск с нуля: все ячейки 10 000 строк `mock_data` совпали с исходными CSV;
* остановка PostgreSQL на 20 секунд и `docker kill` NiFi посреди потока: 10 000 строк без потерь и дублей;
* битые сообщения (не JSON, неверные типы и даты, пустые обязательные поля, переполнения) попали
  в `mock_data_errors`, соседние сообщения записаны;
* повторная отправка всех сообщений и повторный `docker compose up`: ни строк, ни потоков, ни дашбордов больше не стало.

## Остановка

```bash
docker compose down
```

С удалением всех данных:

```bash
docker compose down -v
```
