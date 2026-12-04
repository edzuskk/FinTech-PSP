CREATE DATABASE IF NOT EXISTS fintech_dwh;
USE fintech_dwh;

CREATE TABLE IF NOT EXISTS merchants (
    merchant_id INT NOT NULL,
    merchant_name VARCHAR(100) NOT NULL,
    mcc_code VARCHAR(10) NOT NULL,
    country_code VARCHAR(2) NOT NULL,
    psp_fee_percent DECIMAL(5, 4) NOT NULL,
    created_at DATETIME NOT NULL
)
PRIMARY KEY (merchant_id)
DISTRIBUTED BY HASH (merchant_id) BUCKETS 4
PROPERTIES ("replication_num" = "1");

CREATE TABLE IF NOT EXISTS payments (
    payment_id BIGINT NOT NULL,
    merchant_id INT NOT NULL,
    order_ref VARCHAR(64) NOT NULL,
    amount DECIMAL(18, 2) NOT NULL,
    currency VARCHAR(3) NOT NULL,
    status VARCHAR(20) NOT NULL,
    created_at DATETIME NOT NULL,
    updated_at DATETIME NOT NULL
)
PRIMARY KEY (payment_id)
DISTRIBUTED BY HASH (payment_id) BUCKETS 8
PROPERTIES (
    "replication_num" = "1",
    "colocate_with" = "fintech_payment_group"
);

CREATE TABLE IF NOT EXISTS gw_transactions (
    payment_id BIGINT NOT NULL,
    gw_tx_id BIGINT NOT NULL,
    attempt_no SMALLINT NOT NULL,
    gateway_provider VARCHAR(30) NOT NULL,
    card_scheme VARCHAR(15) NOT NULL,
    arn VARCHAR(32),
    auth_code VARCHAR(12),
    gw_status VARCHAR(20) NOT NULL,
    raw_response JSON,
    created_at DATETIME NOT NULL,
    updated_at DATETIME NOT NULL
)
PRIMARY KEY (payment_id, gw_tx_id)
DISTRIBUTED BY HASH (payment_id) BUCKETS 8
PROPERTIES (
    "replication_num" = "1",
    "colocate_with" = "fintech_payment_group"
);

CREATE TABLE IF NOT EXISTS detailed_payment_settlements (
    payment_id BIGINT NOT NULL,
    settlement_detail_id BIGINT NOT NULL,
    gw_tx_id BIGINT NOT NULL,
    settlement_file_id BIGINT,
    settlement_line_id BIGINT,
    merchant_id INT NOT NULL,
    currency VARCHAR(3) NOT NULL,
    gross_amount DECIMAL(18, 2) NOT NULL,
    interchange_fee DECIMAL(18, 4) NOT NULL,
    scheme_fee DECIMAL(18, 4) NOT NULL,
    psp_fee DECIMAL(18, 4) NOT NULL,
    net_merchant_amount DECIMAL(18, 4) NOT NULL,
    payout_status VARCHAR(25) NOT NULL,
    created_at DATETIME NOT NULL,
    updated_at DATETIME NOT NULL
)
PRIMARY KEY (payment_id, settlement_detail_id)
DISTRIBUTED BY HASH (payment_id) BUCKETS 8
PROPERTIES (
    "replication_num" = "1",
    "colocate_with" = "fintech_payment_group"
);

CREATE TABLE IF NOT EXISTS mc_visa_settlement_files (
    file_id BIGINT NOT NULL,
    file_name VARCHAR(120) NOT NULL,
    card_scheme VARCHAR(15) NOT NULL,
    settlement_date DATE NOT NULL,
    settlement_currency VARCHAR(3) NOT NULL,
    record_count INT NOT NULL,
    total_gross_amount DECIMAL(18, 2) NOT NULL,
    total_interchange_fee DECIMAL(18, 4) NOT NULL,
    total_scheme_fee DECIMAL(18, 4) NOT NULL,
    received_at DATETIME NOT NULL
)
PRIMARY KEY (file_id)
DISTRIBUTED BY HASH (file_id) BUCKETS 4
PROPERTIES ("replication_num" = "1");

CREATE TABLE IF NOT EXISTS mc_visa_settlement_lines (
    line_id BIGINT NOT NULL,
    ingested_at DATETIME NOT NULL,
    arn VARCHAR(32) NOT NULL,
    file_id BIGINT NOT NULL,
    row_num_in_file INT NOT NULL,
    card_scheme VARCHAR(15) NOT NULL,
    tx_amount DECIMAL(18, 2) NOT NULL,
    tx_currency VARCHAR(3) NOT NULL,
    settlement_amount DECIMAL(18, 2) NOT NULL,
    settlement_currency VARCHAR(3) NOT NULL,
    interchange_fee DECIMAL(18, 4) NOT NULL,
    scheme_fee DECIMAL(18, 4) NOT NULL
)
PRIMARY KEY (line_id, ingested_at, arn)
PARTITION BY date_trunc('month', ingested_at)
DISTRIBUTED BY HASH (arn) BUCKETS 8
PROPERTIES ("replication_num" = "1");

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_merchant_daily_clearing
REFRESH ASYNC EVERY (INTERVAL 30 SECOND)
PROPERTIES (
    "replication_num" = "1",
    "mv_rewrite_staleness_second" = "60"
)
AS
SELECT
    date_trunc('day', p.created_at) AS payment_day,
    p.merchant_id,
    m.merchant_name,
    p.currency,
    g.card_scheme,
    d.payout_status,
    COUNT(*) AS transaction_count,
    SUM(d.gross_amount) AS gross_amount,
    SUM(d.interchange_fee) AS interchange_fee,
    SUM(d.scheme_fee) AS scheme_fee,
    SUM(d.psp_fee) AS psp_fee,
    SUM(d.net_merchant_amount) AS net_merchant_amount
FROM payments p
JOIN detailed_payment_settlements d
    ON d.payment_id = p.payment_id
JOIN gw_transactions g
    ON g.payment_id = d.payment_id
   AND g.gw_tx_id = d.gw_tx_id
   AND g.gw_status = 'CAPTURED'
JOIN merchants m
    ON m.merchant_id = p.merchant_id
WHERE p.status = 'CAPTURED'
GROUP BY
    date_trunc('day', p.created_at),
    p.merchant_id,
    m.merchant_name,
    p.currency,
    g.card_scheme,
    d.payout_status;