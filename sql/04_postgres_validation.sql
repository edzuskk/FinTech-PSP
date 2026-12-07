
-- ============================================================================
-- FinTech PSP: PostgreSQL avota datu validācija
-- Datubāze: benchmark_db
-- Izpildīt PostgreSQL SQL klientā (piem., DBeaver).
-- ============================================================================

-- 1. Ierakstu skaits un kontrolsummas visās sešās tabulās.

SELECT
    'merchants' AS tbl,
    COUNT(*) AS cnt,
    SUM(psp_fee_percent)::NUMERIC(38, 4) AS checksum
FROM merchants

UNION ALL

SELECT
    'payments',
    COUNT(*),
    SUM(amount)::NUMERIC(38, 4)
FROM payments

UNION ALL

SELECT
    'gw_transactions',
    COUNT(*),
    SUM(attempt_no)::NUMERIC(38, 4)
FROM gw_transactions

UNION ALL

SELECT
    'mc_visa_settlement_files',
    COUNT(*),
    SUM(total_gross_amount)::NUMERIC(38, 4)
FROM mc_visa_settlement_files

UNION ALL

SELECT
    'mc_visa_settlement_lines',
    COUNT(*),
    SUM(settlement_amount)::NUMERIC(38, 4)
FROM mc_visa_settlement_lines

UNION ALL

SELECT
    'detailed_payment_settlements',
    COUNT(*),
    SUM(net_merchant_amount)::NUMERIC(38, 4)
FROM detailed_payment_settlements;


-- 2. Gateway JSONB un TOAST datu pārbaude.

SELECT
    COUNT(*) AS total_gw_rows,
    COUNT(*) FILTER (WHERE raw_response IS NULL) AS null_payloads,
    COUNT(*) FILTER (
        WHERE NOT (raw_response ? 'bin_country')
    ) AS missing_bin_country,
    MIN(pg_column_size(raw_response)) AS min_json_size_bytes,
    MAX(pg_column_size(raw_response)) AS max_json_size_bytes
FROM gw_transactions;


-- 3. Norēķinu failu un to rindu ierakstu skaita pārbaude.

SELECT
    f.file_id,
    f.file_name,
    f.record_count,
    COUNT(l.line_id) AS actual_line_count,
    f.record_count - COUNT(l.line_id) AS diff_count
FROM mc_visa_settlement_files f
LEFT JOIN mc_visa_settlement_lines l
    ON l.file_id = f.file_id
GROUP BY
    f.file_id,
    f.file_name,
    f.record_count
HAVING f.record_count <> COUNT(l.line_id);


-- 4. Norēķinu failu un to rindu summu pārbaude.

SELECT
    f.file_id,
    f.file_name,
    f.total_gross_amount,
    COALESCE(SUM(l.settlement_amount), 0) AS actual_gross_amount,
    f.total_gross_amount
        - COALESCE(SUM(l.settlement_amount), 0) AS diff_gross,
    f.total_interchange_fee
        - COALESCE(SUM(l.interchange_fee), 0) AS diff_interchange,
    f.total_scheme_fee
        - COALESCE(SUM(l.scheme_fee), 0) AS diff_scheme
FROM mc_visa_settlement_files f
LEFT JOIN mc_visa_settlement_lines l
    ON l.file_id = f.file_id
GROUP BY
    f.file_id,
    f.file_name,
    f.total_gross_amount,
    f.total_interchange_fee,
    f.total_scheme_fee
HAVING
    f.total_gross_amount
        <> COALESCE(SUM(l.settlement_amount), 0)
    OR f.total_interchange_fee
        <> COALESCE(SUM(l.interchange_fee), 0)
    OR f.total_scheme_fee
        <> COALESCE(SUM(l.scheme_fee), 0);


-- 5. Maksājumu un detalizēto norēķinu atbilstība.

SELECT
    COUNT(*) AS missing_or_mismatched_details
FROM payments p
LEFT JOIN detailed_payment_settlements d
    ON d.payment_id = p.payment_id
WHERE p.status = 'CAPTURED'
  AND (
      d.payment_id IS NULL
      OR d.gross_amount <> p.amount
  );


-- 6. Norēķinu matemātikas pārbaude.

SELECT
    COUNT(*) AS broken_math_rows
FROM detailed_payment_settlements
WHERE
    gross_amount
    - interchange_fee
    - scheme_fee
    - psp_fee
    <> net_merchant_amount;


-- 7. Maksājuma dzīves cikla novērošana.

SELECT
    payment_id,
    status,
    created_at,
    updated_at,
    CURRENT_TIMESTAMP AT TIME ZONE 'UTC' AS db_observation_time,
    EXTRACT(
        EPOCH FROM (
            CURRENT_TIMESTAMP - updated_at
        )
    ) AS observed_latency_seconds
FROM payments
ORDER BY updated_at DESC
LIMIT 1;


-- 8. PostgreSQL loģiskās replikācijas publikācijas pārbaude.

SELECT
    pubname,
    schemaname,
    tablename
FROM pg_publication_tables
WHERE pubname = 'fintech_cdc_pub'
ORDER BY tablename;


-- 9. PostgreSQL loģiskās replikācijas slotu stāvoklis.

SELECT
    slot_name,
    plugin,
    slot_type,
    database,
    active,
    restart_lsn,
    confirmed_flush_lsn
FROM pg_replication_slots
WHERE slot_name LIKE 'fintech_%'
ORDER BY slot_name;
