-- ============================================================================
-- BRĪDINĀJUMS: DESTRUKTĪVS SĀKOTNĒJĀS IZVEIDES SKRIPTS.
-- Zemāk esošās DROP TABLE ... CASCADE komandas dzēš projekta tabulas un to atkarības.
-- DROP PUBLICATION aizvieto esošo fintech_cdc_pub publikāciju.
-- Palaist tikai tukšā vai apzināti pārveidojamā testa datubāzē.
-- Pirms palaišanas saglabāt visus datus, kurus nepieciešams paturēt.
-- FinTech PSP / Acquiring Avota Datubāzes Shēma (PostgreSQL)
-- Priekšnosacījums: PostgreSQL konfigurācijā jābūt wal_level = logical
-- Pārbaude: SHOW wal_level;
-- ============================================================================

DROP TABLE IF EXISTS detailed_payment_settlements CASCADE;
DROP TABLE IF EXISTS mc_visa_settlement_lines CASCADE;
DROP TABLE IF EXISTS mc_visa_settlement_files CASCADE;
DROP TABLE IF EXISTS gw_transactions CASCADE;
DROP TABLE IF EXISTS payments CASCADE;
DROP TABLE IF EXISTS merchants CASCADE;

-- 1. Tirgotāju katalogs (maza dimensijas tabula — piemērota Broadcast Join)
CREATE TABLE merchants (
    merchant_id     INT PRIMARY KEY,
    merchant_name   VARCHAR(100) NOT NULL,
    mcc_code        VARCHAR(10) NOT NULL,
    country_code    VARCHAR(2) NOT NULL,
    psp_fee_percent NUMERIC(5, 4) NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL
);

-- 2. Maksājumu pamat-tabula (Core Payments)
CREATE TABLE payments (
    payment_id  BIGINT PRIMARY KEY,
    merchant_id INT NOT NULL REFERENCES merchants(merchant_id),
    order_ref   VARCHAR(64) NOT NULL,
    amount      NUMERIC(18, 2) NOT NULL,
    currency    VARCHAR(3) NOT NULL,
    status      VARCHAR(20) NOT NULL CHECK (status IN ('AUTHORIZED', 'CAPTURED', 'DECLINED')),
    created_at  TIMESTAMPTZ NOT NULL,
    updated_at  TIMESTAMPTZ NOT NULL
);

-- 3. Maksājumu vārtejas (Gateway) mēģinājumi (1:N pret payments; satur ARN un TOAST JSONB)
CREATE TABLE gw_transactions (
    gw_tx_id         BIGINT PRIMARY KEY,
    payment_id       BIGINT NOT NULL REFERENCES payments(payment_id),
    attempt_no       SMALLINT NOT NULL,
    gateway_provider VARCHAR(30) NOT NULL,
    card_scheme      VARCHAR(15) NOT NULL CHECK (card_scheme IN ('VISA', 'MASTERCARD')),
    arn              VARCHAR(32) NULL,       -- Acquirer Reference Number (sasaiste ar MC/Visa failu rindām)
    auth_code        VARCHAR(12) NULL,
    gw_status        VARCHAR(20) NOT NULL CHECK (gw_status IN ('AUTHORIZED', 'CAPTURED', 'DECLINED')),
    raw_response     JSONB NOT NULL,         -- >2.5 KB JSONB lauks (TOAST scenārijam)
    created_at       TIMESTAMPTZ NOT NULL,
    updated_at       TIMESTAMPTZ NOT NULL,
    CONSTRAINT uq_gw_payment_attempt UNIQUE (payment_id, attempt_no)
);

-- Izslēdz LZ saspiešanu, lai >2 KB JSONB lauks vienmēr tiktu iznests PostgreSQL TOAST tabulā
ALTER TABLE gw_transactions ALTER COLUMN raw_response SET STORAGE EXTERNAL;

-- 4. MC / Visa klīringa failu galvenes (1 fails grupē daudzus maksājumus pa shēmu, dienu un valūtu)
CREATE TABLE mc_visa_settlement_files (
    file_id               BIGINT PRIMARY KEY,
    file_name             VARCHAR(120) NOT NULL UNIQUE,
    card_scheme           VARCHAR(15) NOT NULL CHECK (card_scheme IN ('VISA', 'MASTERCARD')),
    settlement_date       DATE NOT NULL,
    settlement_currency   VARCHAR(3) NOT NULL,
    record_count          INT NOT NULL,
    total_gross_amount    NUMERIC(18, 2) NOT NULL,
    total_interchange_fee NUMERIC(18, 4) NOT NULL,
    total_scheme_fee      NUMERIC(18, 4) NOT NULL,
    received_at           TIMESTAMPTZ NOT NULL
);

-- 5. MC / Visa klīringa failu detalizētās rindas (N:1 pret mc_visa_settlement_files; sasaiste ar GW caur ARN)
CREATE TABLE mc_visa_settlement_lines (
    line_id             BIGINT PRIMARY KEY,
    file_id             BIGINT NOT NULL REFERENCES mc_visa_settlement_files(file_id),
    row_num_in_file     INT NOT NULL,
    arn                 VARCHAR(32) NOT NULL UNIQUE,
    card_scheme         VARCHAR(15) NOT NULL CHECK (card_scheme IN ('VISA', 'MASTERCARD')),
    tx_amount           NUMERIC(18, 2) NOT NULL,
    tx_currency         VARCHAR(3) NOT NULL,
    settlement_amount   NUMERIC(18, 2) NOT NULL,
    settlement_currency VARCHAR(3) NOT NULL,
    interchange_fee     NUMERIC(18, 4) NOT NULL,
    scheme_fee          NUMERIC(18, 4) NOT NULL,
    ingested_at         TIMESTAMPTZ NOT NULL,
    CONSTRAINT uq_msl_file_row UNIQUE (file_id, row_num_in_file)
);

-- 6. Detalizētie norēķini par katru veiksmīgo (CAPTURED) maksājumu (1:1 pret CAPTURED payments)
CREATE TABLE detailed_payment_settlements (
    settlement_detail_id BIGINT PRIMARY KEY,
    payment_id           BIGINT NOT NULL UNIQUE REFERENCES payments(payment_id),
    gw_tx_id             BIGINT NOT NULL UNIQUE REFERENCES gw_transactions(gw_tx_id),
    settlement_file_id   BIGINT NULL REFERENCES mc_visa_settlement_files(file_id),
    settlement_line_id   BIGINT NULL UNIQUE REFERENCES mc_visa_settlement_lines(line_id),
    merchant_id          INT NOT NULL REFERENCES merchants(merchant_id),
    currency             VARCHAR(3) NOT NULL,
    gross_amount         NUMERIC(18, 2) NOT NULL,
    interchange_fee      NUMERIC(18, 4) NOT NULL,
    scheme_fee           NUMERIC(18, 4) NOT NULL,
    psp_fee              NUMERIC(18, 4) NOT NULL,
    net_merchant_amount  NUMERIC(18, 4) NOT NULL,
    payout_status        VARCHAR(25) NOT NULL CHECK (payout_status IN ('PENDING_CLEARING', 'READY_FOR_PAYOUT', 'PAID_OUT')),
    created_at           TIMESTAMPTZ NOT NULL,
    updated_at           TIMESTAMPTZ NOT NULL
);

-- ============================================================================
-- Operatīvie indeksi ātrai regulārā ģeneratora (03_regular_loader_fintech_pg.py) darbībai
-- ============================================================================
CREATE INDEX idx_payments_status_created
    ON payments (created_at)
    WHERE status = 'AUTHORIZED';

CREATE INDEX idx_gw_payment_id
    ON gw_transactions (payment_id);

CREATE INDEX idx_gw_arn
    ON gw_transactions (arn)
    WHERE arn IS NOT NULL;

CREATE INDEX idx_msl_file_id
    ON mc_visa_settlement_lines (file_id);

CREATE INDEX idx_dps_payout_status_created
    ON detailed_payment_settlements (payout_status, created_at)
    WHERE payout_status IN ('PENDING_CLEARING', 'READY_FOR_PAYOUT');

-- ============================================================================
-- Loģiskās replikācijas publikācija (Flink PostgreSQL CDC pgoutput konektoram)
-- ============================================================================
DROP PUBLICATION IF EXISTS fintech_cdc_pub;
CREATE PUBLICATION fintech_cdc_pub FOR TABLE
    merchants,
    payments,
    gw_transactions,
    mc_visa_settlement_files,
    mc_visa_settlement_lines,
    detailed_payment_settlements;