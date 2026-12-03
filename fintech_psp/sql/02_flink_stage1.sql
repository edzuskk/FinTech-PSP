SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '1';
SET 'execution.checkpointing.interval' = '30s';
SET 'execution.checkpointing.storage' = 'filesystem';
SET 'state.checkpoints.dir' = 'file:///data/binance/fintech-checkpoints';
SET 'table.optimizer.reuse-sub-plan-enabled' = 'true';

CREATE TABLE src_merchants (
    merchant_id INT,
    merchant_name STRING,
    mcc_code STRING,
    country_code STRING,
    psp_fee_percent DECIMAL(5, 4),
    created_at TIMESTAMP_LTZ(3),
    PRIMARY KEY (merchant_id) NOT ENFORCED
) WITH (
    'connector' = 'postgres-cdc',
    'hostname' = 'timescaledb',
    'port' = '5432',
    'username' = 'postgres',
    'password' = 'PG_PASSWORD',
    'database-name' = 'benchmark_db',
    'schema-name' = 'public',
    'table-name' = 'merchants',
    'slot.name' = 'fintech_merchants_slot',
    'decoding.plugin.name' = 'pgoutput',
    'debezium.publication.name' = 'fintech_cdc_pub',
    'connect.max-retries' = '10',
    'changelog-mode' = 'upsert',
    'scan.incremental.snapshot.enabled' = 'false'
);

CREATE TABLE src_payments (
    payment_id BIGINT,
    merchant_id INT,
    order_ref STRING,
    amount DECIMAL(18, 2),
    currency STRING,
    status STRING,
    created_at TIMESTAMP_LTZ(3),
    updated_at TIMESTAMP_LTZ(3),
    PRIMARY KEY (payment_id) NOT ENFORCED
) WITH (
    'connector' = 'postgres-cdc',
    'hostname' = 'timescaledb',
    'port' = '5432',
    'username' = 'postgres',
    'password' = 'PG_PASSWORD',
    'database-name' = 'benchmark_db',
    'schema-name' = 'public',
    'table-name' = 'payments',
    'slot.name' = 'fintech_payments_slot',
    'decoding.plugin.name' = 'pgoutput',
    'debezium.publication.name' = 'fintech_cdc_pub',
    'connect.max-retries' = '10',
    'changelog-mode' = 'upsert',
    'scan.incremental.snapshot.enabled' = 'true',
    'scan.incremental.snapshot.chunk.size' = '4096',
    'scan.snapshot.fetch.size' = '512',
    'scan.incremental.snapshot.unbounded-chunk-first.enabled' = 'true'
);

CREATE TABLE src_gw_transactions (
    gw_tx_id BIGINT,
    payment_id BIGINT,
    attempt_no SMALLINT,
    gateway_provider STRING,
    card_scheme STRING,
    arn STRING,
    auth_code STRING,
    gw_status STRING,
    raw_response STRING,
    created_at TIMESTAMP_LTZ(3),
    updated_at TIMESTAMP_LTZ(3),
    PRIMARY KEY (gw_tx_id) NOT ENFORCED
) WITH (
    'connector' = 'postgres-cdc',
    'hostname' = 'timescaledb',
    'port' = '5432',
    'username' = 'postgres',
    'password' = 'PG_PASSWORD',
    'database-name' = 'benchmark_db',
    'schema-name' = 'public',
    'table-name' = 'gw_transactions',
    'slot.name' = 'fintech_gw_transactions_slot',
    'decoding.plugin.name' = 'pgoutput',
    'debezium.publication.name' = 'fintech_cdc_pub',
    'connect.max-retries' = '10',
    'changelog-mode' = 'upsert',
    'scan.incremental.snapshot.enabled' = 'true',
    'scan.incremental.snapshot.chunk.size' = '4096',
    'scan.snapshot.fetch.size' = '512',
    'scan.incremental.snapshot.unbounded-chunk-first.enabled' = 'true',
    'scan.startup.mode' = 'initial'
);

CREATE TABLE sr_merchants (
    merchant_id INT,
    merchant_name STRING,
    mcc_code STRING,
    country_code STRING,
    psp_fee_percent DECIMAL(5, 4),
    created_at TIMESTAMP_LTZ(3),
    PRIMARY KEY (merchant_id) NOT ENFORCED
) WITH (
    'connector' = 'starrocks',
    'jdbc-url' = 'jdbc:mysql://fintech-starrocks-live:9030',
    'load-url' = 'fintech-starrocks-live:8030',
    'username' = 'root',
    'password' = '',
    'database-name' = 'fintech_dwh',
    'table-name' = 'merchants',
    'sink.buffer-flush.max-rows' = '64000',
    'sink.buffer-flush.max-bytes' = '67108864',
    'sink.buffer-flush.interval-ms' = '3000'
);

CREATE TABLE sr_payments (
    payment_id BIGINT,
    merchant_id INT,
    order_ref STRING,
    amount DECIMAL(18, 2),
    currency STRING,
    status STRING,
    created_at TIMESTAMP_LTZ(3),
    updated_at TIMESTAMP_LTZ(3),
    PRIMARY KEY (payment_id) NOT ENFORCED
) WITH (
    'connector' = 'starrocks',
    'jdbc-url' = 'jdbc:mysql://fintech-starrocks-live:9030',
    'load-url' = 'fintech-starrocks-live:8030',
    'username' = 'root',
    'password' = '',
    'database-name' = 'fintech_dwh',
    'table-name' = 'payments',
    'sink.buffer-flush.max-rows' = '64000',
    'sink.buffer-flush.max-bytes' = '67108864',
    'sink.buffer-flush.interval-ms' = '3000'
);

CREATE TABLE sr_gw_full (
    payment_id BIGINT,
    gw_tx_id BIGINT,
    attempt_no SMALLINT,
    gateway_provider STRING,
    card_scheme STRING,
    arn STRING,
    auth_code STRING,
    gw_status STRING,
    raw_response STRING,
    created_at TIMESTAMP_LTZ(3),
    updated_at TIMESTAMP_LTZ(3),
    PRIMARY KEY (payment_id, gw_tx_id) NOT ENFORCED
) WITH (
    'connector' = 'starrocks',
    'jdbc-url' = 'jdbc:mysql://fintech-starrocks-live:9030',
    'load-url' = 'fintech-starrocks-live:8030',
    'username' = 'root',
    'password' = '',
    'database-name' = 'fintech_dwh',
    'table-name' = 'gw_transactions',
    'sink.buffer-flush.max-rows' = '64000',
    'sink.buffer-flush.max-bytes' = '67108864',
    'sink.buffer-flush.interval-ms' = '3000'
);

CREATE TABLE sr_gw_partial (
    payment_id BIGINT,
    gw_tx_id BIGINT,
    attempt_no SMALLINT,
    gateway_provider STRING,
    card_scheme STRING,
    arn STRING,
    auth_code STRING,
    gw_status STRING,
    created_at TIMESTAMP_LTZ(3),
    updated_at TIMESTAMP_LTZ(3),
    PRIMARY KEY (payment_id, gw_tx_id) NOT ENFORCED
) WITH (
    'connector' = 'starrocks',
    'jdbc-url' = 'jdbc:mysql://fintech-starrocks-live:9030',
    'load-url' = 'fintech-starrocks-live:8030',
    'username' = 'root',
    'password' = '',
    'database-name' = 'fintech_dwh',
    'table-name' = 'gw_transactions',
    'sink.properties.partial_update' = 'true',
    'sink.buffer-flush.max-rows' = '64000',
    'sink.buffer-flush.max-bytes' = '67108864',
    'sink.buffer-flush.interval-ms' = '3000'
);

EXECUTE STATEMENT SET
BEGIN
    INSERT INTO sr_merchants
        SELECT * FROM src_merchants;

    INSERT INTO sr_payments
        SELECT * FROM src_payments;

    INSERT INTO sr_gw_full
        SELECT
            payment_id, gw_tx_id, attempt_no, gateway_provider, card_scheme,
            arn, auth_code, gw_status, raw_response, created_at, updated_at
        FROM src_gw_transactions
        WHERE raw_response IS NULL
           OR raw_response <> '__debezium_unavailable_value';

    INSERT INTO sr_gw_partial
        SELECT
            payment_id, gw_tx_id, attempt_no, gateway_provider, card_scheme,
            arn, auth_code, gw_status, created_at, updated_at
        FROM src_gw_transactions
        WHERE raw_response = '__debezium_unavailable_value';
END;
