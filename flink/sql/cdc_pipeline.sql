SET 'execution.runtime-mode' = 'streaming';
SET 'table.local-time-zone' = 'UTC';
SET 'parallelism.default' = '3';
SET 'execution.checkpointing.interval' = '10s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
SET 'execution.checkpointing.min-pause' = '5s';
SET 'execution.checkpointing.timeout' = '2min';
SET 'execution.checkpointing.max-concurrent-checkpoints' = '1';
SET 'table.exec.source.cdc-events-duplicate' = 'true';
SET 'sql-client.execution.result-mode' = 'tableau';
SET 'pipeline.name' = 'mysql-orders-cdc-to-postgres';

-- Normalized Debezium changelog source.
-- Flink interprets c/r/u/d as INSERT/UPDATE/DELETE records.
CREATE TABLE orders_cdc (
    source_event_ts TIMESTAMP_LTZ(3)
        METADATA FROM 'value.source.timestamp' VIRTUAL,
    source_database STRING
        METADATA FROM 'value.source.database' VIRTUAL,
    source_table STRING
        METADATA FROM 'value.source.table' VIRTUAL,
    source_properties MAP<STRING, STRING>
        METADATA FROM 'value.source.properties' VIRTUAL,
    kafka_partition INT
        METADATA FROM 'partition' VIRTUAL,
    kafka_offset BIGINT
        METADATA FROM 'offset' VIRTUAL,
    kafka_timestamp TIMESTAMP_LTZ(3)
        METADATA FROM 'timestamp' VIRTUAL,

    order_id BIGINT,
    customer_id BIGINT,
    status STRING,
    amount STRING,
    currency STRING,
    shipping_address STRING,
    created_at TIMESTAMP_LTZ(3),
    updated_at TIMESTAMP_LTZ(3),

    PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
    'connector' = 'kafka',
    'topic' = 'mysql.shop.orders',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'flink-orders-current-v1',
    'properties.isolation.level' = 'read_committed',
    'scan.startup.mode' = 'earliest-offset',
    'scan.topic-partition-discovery.interval' = '30s',
    'value.format' = 'debezium-json',
    'debezium-json.schema-include' = 'false',
    'debezium-json.ignore-parse-errors' = 'false',
    'debezium-json.timestamp-format.standard' = 'ISO-8601'
);

-- Raw event source used for immutable auditing and reject routing.
-- This reads the same topic with a separate consumer group.
CREATE TABLE orders_raw (
    `before` ROW<
        order_id BIGINT,
        customer_id BIGINT,
        status STRING,
        amount STRING,
        currency STRING,
        shipping_address STRING,
        created_at STRING,
        updated_at STRING
    >,
    `after` ROW<
        order_id BIGINT,
        customer_id BIGINT,
        status STRING,
        amount STRING,
        currency STRING,
        shipping_address STRING,
        created_at STRING,
        updated_at STRING
    >,
    `source` ROW<
        version STRING,
        connector STRING,
        name STRING,
        ts_ms BIGINT,
        snapshot STRING,
        db STRING,
        `table` STRING,
        server_id BIGINT,
        gtid STRING,
        file STRING,
        pos BIGINT,
        `row` INT
    >,
    op STRING,
    ts_ms BIGINT,

    topic_name STRING METADATA FROM 'topic' VIRTUAL,
    kafka_partition INT METADATA FROM 'partition' VIRTUAL,
    kafka_offset BIGINT METADATA FROM 'offset' VIRTUAL,
    kafka_timestamp TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL
) WITH (
    'connector' = 'kafka',
    'topic' = 'mysql.shop.orders',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'flink-orders-audit-v1',
    'properties.isolation.level' = 'read_committed',
    'scan.startup.mode' = 'earliest-offset',
    'scan.topic-partition-discovery.interval' = '30s',
    'format' = 'json',
    'json.fail-on-missing-field' = 'false',
    'json.ignore-parse-errors' = 'true'
);


-- Byte-for-byte Kafka value capture. This branch remains readable even when
-- the structured JSON branch cannot parse a new or malformed payload.
CREATE TABLE orders_raw_payload (
    payload STRING,
    topic_name STRING METADATA FROM 'topic' VIRTUAL,
    kafka_partition INT METADATA FROM 'partition' VIRTUAL,
    kafka_offset BIGINT METADATA FROM 'offset' VIRTUAL,
    kafka_timestamp TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL
) WITH (
    'connector' = 'kafka',
    'topic' = 'mysql.shop.orders',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'flink-orders-raw-payload-v1',
    'properties.isolation.level' = 'read_committed',
    'scan.startup.mode' = 'earliest-offset',
    'scan.topic-partition-discovery.interval' = '30s',
    'value.format' = 'raw',
    'raw.charset' = 'UTF-8'
);

CREATE TABLE pg_orders_current (
    order_id BIGINT,
    customer_id BIGINT,
    status STRING,
    amount DECIMAL(12,2),
    currency STRING,
    shipping_address STRING,
    created_at TIMESTAMP(3),
    updated_at TIMESTAMP(3),
    source_event_ts TIMESTAMP_LTZ(3),
    kafka_partition INT,
    kafka_offset BIGINT,
    PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres:5432/analytics',
    'table-name' = 'orders_current',
    'username' = 'postgres',
    'password' = 'postgres',
    'driver' = 'org.postgresql.Driver',
    'sink.buffer-flush.max-rows' = '500',
    'sink.buffer-flush.interval' = '1s',
    'sink.max-retries' = '5'
);

CREATE TABLE pg_orders_valid_current (
    order_id BIGINT,
    customer_id BIGINT,
    status STRING,
    amount DECIMAL(12,2),
    currency STRING,
    shipping_address STRING,
    created_at TIMESTAMP(3),
    updated_at TIMESTAMP(3),
    source_event_ts TIMESTAMP_LTZ(3),
    kafka_partition INT,
    kafka_offset BIGINT,
    PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres:5432/analytics',
    'table-name' = 'orders_valid_current',
    'username' = 'postgres',
    'password' = 'postgres',
    'driver' = 'org.postgresql.Driver',
    'sink.buffer-flush.max-rows' = '500',
    'sink.buffer-flush.interval' = '1s',
    'sink.max-retries' = '5'
);

CREATE TABLE pg_cdc_event_audit (
    event_id STRING,
    topic_name STRING,
    kafka_partition INT,
    kafka_offset BIGINT,
    operation STRING,
    order_id BIGINT,
    source_file STRING,
    source_position BIGINT,
    source_row INT,
    source_gtid STRING,
    source_ts_ms BIGINT,
    kafka_ts_ms BIGINT,
    validation_status STRING,
    validation_reason STRING,
    before_state STRING,
    after_state STRING,
    PRIMARY KEY (event_id) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres:5432/analytics',
    'table-name' = 'cdc_event_audit',
    'username' = 'postgres',
    'password' = 'postgres',
    'driver' = 'org.postgresql.Driver',
    'sink.buffer-flush.max-rows' = '500',
    'sink.buffer-flush.interval' = '1s',
    'sink.max-retries' = '5'
);

CREATE TABLE pg_cdc_rejects (
    event_id STRING,
    order_id BIGINT,
    operation STRING,
    reason STRING,
    amount_raw STRING,
    status_raw STRING,
    currency_raw STRING,
    source_file STRING,
    source_position BIGINT,
    kafka_partition INT,
    kafka_offset BIGINT,
    PRIMARY KEY (event_id) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres:5432/analytics',
    'table-name' = 'cdc_rejects',
    'username' = 'postgres',
    'password' = 'postgres',
    'driver' = 'org.postgresql.Driver',
    'sink.buffer-flush.max-rows' = '200',
    'sink.buffer-flush.interval' = '1s',
    'sink.max-retries' = '5'
);


CREATE TABLE pg_cdc_raw_events (
    event_id STRING,
    topic_name STRING,
    kafka_partition INT,
    kafka_offset BIGINT,
    kafka_timestamp TIMESTAMP_LTZ(3),
    payload STRING,
    is_tombstone BOOLEAN,
    PRIMARY KEY (event_id) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres:5432/analytics',
    'table-name' = 'cdc_raw_events',
    'username' = 'postgres',
    'password' = 'postgres',
    'driver' = 'org.postgresql.Driver',
    'sink.buffer-flush.max-rows' = '500',
    'sink.buffer-flush.interval' = '1s',
    'sink.max-retries' = '5'
);

CREATE VIEW orders_typed AS
SELECT
    order_id,
    customer_id,
    status,
    TRY_CAST(amount AS DECIMAL(12,2)) AS amount,
    currency,
    shipping_address,
    CAST(created_at AS TIMESTAMP(3)) AS created_at,
    CAST(updated_at AS TIMESTAMP(3)) AS updated_at,
    source_event_ts,
    kafka_partition,
    kafka_offset
FROM orders_cdc;

CREATE VIEW orders_validated AS
SELECT *
FROM orders_typed
WHERE
    order_id IS NOT NULL
    AND customer_id IS NOT NULL
    AND amount IS NOT NULL
    AND amount >= CAST(0 AS DECIMAL(12,2))
    AND currency IN ('INR', 'USD', 'EUR')
    AND status IN (
        'CREATED', 'PAID', 'PROCESSING',
        'SHIPPED', 'DELIVERED', 'CANCELLED'
    );

CREATE VIEW order_event_enriched AS
SELECT
    MD5(
        CONCAT(
            topic_name, '|',
            CAST(kafka_partition AS STRING), '|',
            CAST(kafka_offset AS STRING)
        )
    ) AS event_id,
    topic_name,
    kafka_partition,
    kafka_offset,
    CASE op
        WHEN 'c' THEN 'CREATE'
        WHEN 'r' THEN 'SNAPSHOT_READ'
        WHEN 'u' THEN 'UPDATE'
        WHEN 'd' THEN 'DELETE'
        ELSE COALESCE(op, 'UNKNOWN')
    END AS operation,
    COALESCE(`after`.order_id, `before`.order_id) AS order_id,
    `source`.file AS source_file,
    `source`.pos AS source_position,
    `source`.`row` AS source_row,
    `source`.gtid AS source_gtid,
    `source`.ts_ms AS source_ts_ms,
    CAST(UNIX_TIMESTAMP(CAST(kafka_timestamp AS STRING)) * 1000 AS BIGINT) AS kafka_ts_ms,

    CASE
        WHEN op = 'd' THEN 'PASS'
        WHEN `after`.order_id IS NULL THEN 'FAIL'
        WHEN `after`.customer_id IS NULL THEN 'FAIL'
        WHEN TRY_CAST(`after`.amount AS DECIMAL(12,2)) IS NULL THEN 'FAIL'
        WHEN TRY_CAST(`after`.amount AS DECIMAL(12,2)) < CAST(0 AS DECIMAL(12,2)) THEN 'FAIL'
        WHEN `after`.currency NOT IN ('INR', 'USD', 'EUR') THEN 'FAIL'
        WHEN `after`.status NOT IN (
            'CREATED', 'PAID', 'PROCESSING',
            'SHIPPED', 'DELIVERED', 'CANCELLED'
        ) THEN 'FAIL'
        ELSE 'PASS'
    END AS validation_status,

    CASE
        WHEN op = 'd' THEN 'DELETE_EVENT'
        WHEN `after`.order_id IS NULL THEN 'ORDER_ID_NULL'
        WHEN `after`.customer_id IS NULL THEN 'CUSTOMER_ID_NULL'
        WHEN TRY_CAST(`after`.amount AS DECIMAL(12,2)) IS NULL THEN 'AMOUNT_NOT_NUMERIC'
        WHEN TRY_CAST(`after`.amount AS DECIMAL(12,2)) < CAST(0 AS DECIMAL(12,2)) THEN 'NEGATIVE_AMOUNT'
        WHEN `after`.currency NOT IN ('INR', 'USD', 'EUR') THEN 'INVALID_CURRENCY'
        WHEN `after`.status NOT IN (
            'CREATED', 'PAID', 'PROCESSING',
            'SHIPPED', 'DELIVERED', 'CANCELLED'
        ) THEN 'INVALID_STATUS'
        ELSE 'VALID'
    END AS validation_reason,

    CONCAT(
        'order_id=', COALESCE(CAST(`before`.order_id AS STRING), 'null'),
        ',customer_id=', COALESCE(CAST(`before`.customer_id AS STRING), 'null'),
        ',status=', COALESCE(`before`.status, 'null'),
        ',amount=', COALESCE(`before`.amount, 'null'),
        ',currency=', COALESCE(`before`.currency, 'null')
    ) AS before_state,

    CONCAT(
        'order_id=', COALESCE(CAST(`after`.order_id AS STRING), 'null'),
        ',customer_id=', COALESCE(CAST(`after`.customer_id AS STRING), 'null'),
        ',status=', COALESCE(`after`.status, 'null'),
        ',amount=', COALESCE(`after`.amount, 'null'),
        ',currency=', COALESCE(`after`.currency, 'null')
    ) AS after_state,

    `after`.amount AS amount_raw,
    `after`.status AS status_raw,
    `after`.currency AS currency_raw
FROM orders_raw
WHERE op IS NOT NULL;


CREATE VIEW raw_payload_enriched AS
SELECT
    MD5(
        CONCAT(
            topic_name, '|',
            CAST(kafka_partition AS STRING), '|',
            CAST(kafka_offset AS STRING)
        )
    ) AS event_id,
    topic_name,
    kafka_partition,
    kafka_offset,
    kafka_timestamp,
    payload,
    payload IS NULL AS is_tombstone
FROM orders_raw_payload;

EXECUTE STATEMENT SET
BEGIN
    INSERT INTO pg_orders_current
    SELECT
        order_id,
        customer_id,
        status,
        amount,
        currency,
        shipping_address,
        created_at,
        updated_at,
        source_event_ts,
        kafka_partition,
        kafka_offset
    FROM orders_typed;

    INSERT INTO pg_orders_valid_current
    SELECT
        order_id,
        customer_id,
        status,
        amount,
        currency,
        shipping_address,
        created_at,
        updated_at,
        source_event_ts,
        kafka_partition,
        kafka_offset
    FROM orders_validated;


    INSERT INTO pg_cdc_raw_events
    SELECT
        event_id,
        topic_name,
        kafka_partition,
        kafka_offset,
        kafka_timestamp,
        payload,
        is_tombstone
    FROM raw_payload_enriched;

    INSERT INTO pg_cdc_event_audit
    SELECT
        event_id,
        topic_name,
        kafka_partition,
        kafka_offset,
        operation,
        order_id,
        source_file,
        source_position,
        source_row,
        source_gtid,
        source_ts_ms,
        kafka_ts_ms,
        validation_status,
        validation_reason,
        before_state,
        after_state
    FROM order_event_enriched;

    INSERT INTO pg_cdc_rejects
    SELECT
        event_id,
        order_id,
        operation,
        validation_reason,
        amount_raw,
        status_raw,
        currency_raw,
        source_file,
        source_position,
        kafka_partition,
        kafka_offset
    FROM order_event_enriched
    WHERE validation_status = 'FAIL';
END;
