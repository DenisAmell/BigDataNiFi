-- =====================================================================
-- Целевые таблицы. Скрипт выполняется автоматически при первом старте
-- контейнера postgres (docker-entrypoint-initdb.d).
--
-- mock_data наполняет NiFi в режиме streaming: одна строка = одно сообщение
-- Kafka = одна строка CSV, без агрегаций. Поле id повторяется 1..1000 в каждом
-- файле, поэтому ключ — пара (source_file, id). NiFi пишет UPSERT по этому
-- ключу, и повторная обработка сообщений не создаёт дублей.
--
-- Значения, которые нельзя привести к типу колонки, сюда не попадают:
-- сообщение целиком уходит в mock_data_errors.
-- =====================================================================

CREATE TABLE IF NOT EXISTS mock_data (
    source_file          TEXT    NOT NULL,
    id                   INTEGER NOT NULL,

    customer_first_name  TEXT,
    customer_last_name   TEXT,
    customer_age         INTEGER,
    customer_email       TEXT    NOT NULL,
    customer_country     TEXT,
    customer_postal_code TEXT,
    customer_pet_type    TEXT,
    customer_pet_name    TEXT,
    customer_pet_breed   TEXT,

    seller_first_name    TEXT,
    seller_last_name     TEXT,
    seller_email         TEXT,
    seller_country       TEXT,
    seller_postal_code   TEXT,

    product_name         TEXT    NOT NULL,
    product_category     TEXT    NOT NULL,
    product_price        NUMERIC(10, 2),
    product_quantity     INTEGER,

    sale_date            DATE    NOT NULL,
    sale_customer_id     INTEGER,
    sale_seller_id       INTEGER,
    sale_product_id      INTEGER,
    sale_quantity        INTEGER NOT NULL,
    sale_total_price     NUMERIC(12, 2) NOT NULL,

    store_name           TEXT    NOT NULL,
    store_location       TEXT,
    store_city           TEXT,
    store_state          TEXT,
    store_country        TEXT,
    store_phone          TEXT,
    store_email          TEXT,

    pet_category         TEXT,
    product_weight       NUMERIC(8, 2),
    product_color        TEXT,
    product_size         TEXT,
    product_brand        TEXT    NOT NULL,
    product_material     TEXT,
    product_description  TEXT,
    product_rating       NUMERIC(3, 1),
    product_reviews      INTEGER,
    product_release_date DATE,
    product_expiry_date  DATE,

    supplier_name        TEXT    NOT NULL,
    supplier_contact     TEXT,
    supplier_email       TEXT,
    supplier_phone       TEXT,
    supplier_address     TEXT,
    supplier_city        TEXT,
    supplier_country     TEXT,

    loaded_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (source_file, id)
);

CREATE INDEX IF NOT EXISTS ix_mock_data_sale_date ON mock_data (sale_date);

COMMENT ON TABLE mock_data IS 'Сырые продажи из Kafka (NiFi, streaming, без агрегаций)';

-- Сообщения, которые не удалось разобрать или записать (dead letter)
CREATE TABLE IF NOT EXISTS mock_data_errors (
    kafka_topic     TEXT    NOT NULL,
    kafka_partition INTEGER NOT NULL,
    kafka_offset    BIGINT  NOT NULL,
    error           TEXT,
    payload         TEXT,
    failed_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (kafka_topic, kafka_partition, kafka_offset)
);

COMMENT ON TABLE mock_data_errors IS 'Dead letter: сообщения Kafka, не попавшие в mock_data';
