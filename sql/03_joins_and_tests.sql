
-- ============================================================================
-- FinTech PSP: StarRocks JOIN, MV un datu konsekvences pārbaudes
-- Datubāze: fintech_dwh
-- Izpildīt StarRocks SQL klientā (piem., DBeaver).
-- ============================================================================

USE fintech_dwh;

-- ============================================================================
-- 1. COLOCATE JOIN / maksājumu un norēķinu analītika
-- ============================================================================

EXPLAIN ANALYZE
SELECT
    g.gateway_provider,
    d.payout_status,
    SUM(d.gross_amount) AS gross_amount,
    SUM(d.net_merchant_amount) AS net_merchant_amount
FROM payments p
JOIN gw_transactions g
    ON g.payment_id = p.payment_id
   AND g.gw_status = 'CAPTURED'
JOIN detailed_payment_settlements d
    ON d.payment_id = p.payment_id
   AND d.gw_tx_id = g.gw_tx_id
WHERE p.status = 'CAPTURED'
GROUP BY g.gateway_provider, d.payout_status;


-- ============================================================================
-- 2. JOIN ar tirgotāju dimensiju un norēķinu failiem
-- ============================================================================

EXPLAIN ANALYZE
SELECT
    m.country_code,
    f.card_scheme,
    d.payout_status,
    SUM(d.gross_amount) AS gross_amount,
    SUM(d.net_merchant_amount) AS net_merchant_amount
FROM payments p
JOIN gw_transactions g
    ON g.payment_id = p.payment_id
   AND g.gw_status = 'CAPTURED'
JOIN detailed_payment_settlements d
    ON d.payment_id = p.payment_id
   AND d.gw_tx_id = g.gw_tx_id
JOIN merchants m
    ON m.merchant_id = p.merchant_id
LEFT JOIN mc_visa_settlement_files f
    ON f.file_id = d.settlement_file_id
WHERE p.status = 'CAPTURED'
GROUP BY m.country_code, f.card_scheme, d.payout_status;


-- ============================================================================
-- 3. JOIN pēc ARN starp Gateway un klīringa rindām
-- ============================================================================

EXPLAIN ANALYZE
SELECT
    g.card_scheme,
    COUNT(*) AS matched_lines,
    SUM(l.settlement_amount) AS settlement_amount
FROM gw_transactions g
JOIN mc_visa_settlement_lines l
    ON l.arn = g.arn
WHERE g.arn IS NOT NULL
GROUP BY g.card_scheme;


-- ============================================================================
-- 4. Materializētā skata vaicājuma plāna pārbaude
-- ============================================================================

EXPLAIN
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


-- ============================================================================
-- 5. StarRocks tabulu ierakstu skaits un kontrolsummas
-- ============================================================================

SELECT
    'merchants' AS tbl,
    COUNT(*) AS cnt,
    SUM(psp_fee_percent) AS checksum
FROM merchants

UNION ALL

SELECT
    'payments',
    COUNT(*),
    SUM(amount)
FROM payments

UNION ALL

SELECT
    'gw_transactions',
    COUNT(*),
    SUM(attempt_no)
FROM gw_transactions

UNION ALL

SELECT
    'mc_visa_settlement_files',
    COUNT(*),
    SUM(total_gross_amount)
FROM mc_visa_settlement_files

UNION ALL

SELECT
    'mc_visa_settlement_lines',
    COUNT(*),
    SUM(settlement_amount)
FROM mc_visa_settlement_lines

UNION ALL

SELECT
    'detailed_payment_settlements',
    COUNT(*),
    SUM(net_merchant_amount)
FROM detailed_payment_settlements;


-- ============================================================================
-- 6. JSON datu kvalitātes pārbaude
-- ============================================================================

SET query_timeout = 1800;

SELECT
    COUNT(*) AS total_gw_rows,
    SUM(CASE WHEN raw_response IS NULL THEN 1 ELSE 0 END) AS null_payloads,
    SUM(
        CASE
            WHEN get_json_string(raw_response, '$.bin_country') IS NULL
            THEN 1
            ELSE 0
        END
    ) AS broken_json_rows,
    MIN(LENGTH(CAST(raw_response AS STRING))) AS min_json_length
FROM gw_transactions;


-- ============================================================================
-- 7. Norēķinu failu un rindu summu konsekvence
-- ============================================================================
-- Ja vaicājums atgriež 0 rindas, pārbaudītās summas un ierakstu skaits sakrīt.

SELECT
    f.file_id,
    f.file_name,
    f.record_count - COUNT(l.line_id) AS diff_cnt,
    f.total_gross_amount - COALESCE(SUM(l.settlement_amount), 0) AS diff_gross,
    f.total_interchange_fee - COALESCE(SUM(l.interchange_fee), 0) AS diff_ic,
    f.total_scheme_fee - COALESCE(SUM(l.scheme_fee), 0) AS diff_sf
FROM mc_visa_settlement_files f
LEFT JOIN mc_visa_settlement_lines l
    ON l.file_id = f.file_id
GROUP BY
    f.file_id,
    f.file_name,
    f.record_count,
    f.total_gross_amount,
    f.total_interchange_fee,
    f.total_scheme_fee
HAVING
    f.record_count - COUNT(l.line_id) <> 0
    OR f.total_gross_amount - COALESCE(SUM(l.settlement_amount), 0) <> 0
    OR f.total_interchange_fee - COALESCE(SUM(l.interchange_fee), 0) <> 0
    OR f.total_scheme_fee - COALESCE(SUM(l.scheme_fee), 0) <> 0;


-- ============================================================================
-- 8. Maksājumu un detalizēto norēķinu atbilstība
-- ============================================================================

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


-- ============================================================================
-- 9. ARN un norēķinu failu saišu pārbaude
-- ============================================================================

SELECT
    COUNT(*) AS broken_arn_links
FROM detailed_payment_settlements d
LEFT JOIN gw_transactions g
    ON g.payment_id = d.payment_id
   AND g.gw_tx_id = d.gw_tx_id
LEFT JOIN mc_visa_settlement_lines l
    ON l.line_id = d.settlement_line_id
WHERE d.payout_status IN ('READY_FOR_PAYOUT', 'PAID_OUT')
  AND (
      g.gw_tx_id IS NULL
      OR l.line_id IS NULL
      OR g.arn IS NULL
      OR g.arn <> l.arn
      OR d.settlement_file_id IS NULL
      OR d.settlement_file_id <> l.file_id
  );


-- ============================================================================
-- 10. Norēķinu matemātikas pārbaude
-- ============================================================================

SELECT
    COUNT(*) AS broken_math_rows
FROM detailed_payment_settlements
WHERE
    gross_amount
    - interchange_fee
    - scheme_fee
    - psp_fee
    <> net_merchant_amount;


-- ============================================================================
-- 11. JSON analītika: apstiprinājumu īpatsvars pēc vārtejas un valsts
-- ============================================================================

SELECT
    gateway_provider,
    get_json_string(raw_response, '$.bin_country') AS bin_country,
    COUNT(*) AS total_attempts,
    SUM(
        CASE WHEN gw_status = 'CAPTURED' THEN 1 ELSE 0 END
    ) AS captured_attempts,
    ROUND(
        100.0 * SUM(
            CASE WHEN gw_status = 'CAPTURED' THEN 1 ELSE 0 END
        ) / COUNT(*),
        2
    ) AS approval_rate_pct
FROM gw_transactions
GROUP BY
    gateway_provider,
    get_json_string(raw_response, '$.bin_country')
ORDER BY gateway_provider, bin_country;


-- ============================================================================
-- 12. JSON analītika: biežākie atteikumu kodi
-- ============================================================================

SELECT
    gateway_provider,
    get_json_string(raw_response, '$.bin_country') AS bin_country,
    get_json_string(raw_response, '$.decline_code') AS decline_code,
    COUNT(*) AS declines
FROM gw_transactions
WHERE gw_status = 'DECLINED'
GROUP BY
    gateway_provider,
    get_json_string(raw_response, '$.bin_country'),
    get_json_string(raw_response, '$.decline_code')
ORDER BY declines DESC
LIMIT 20;


-- ============================================================================
-- 13. Maksājuma dzīves cikla pārbaude
-- ============================================================================

SELECT
    p.payment_id,
    p.status AS payment_status,
    d.payout_status,
    d.settlement_file_id,
    p.updated_at AS payment_updated_at,
    d.updated_at AS settlement_updated_at
FROM payments p
LEFT JOIN detailed_payment_settlements d
    ON d.payment_id = p.payment_id
ORDER BY p.updated_at DESC
LIMIT 1;


-- ============================================================================
-- 14. StarRocks novērotās datu atjaunināšanas aiztures pārbaude
-- ============================================================================

SELECT
    payment_id,
    status,
    updated_at,
    NOW(3) AS db_observation_time,
    TIMESTAMPDIFF(SECOND, updated_at, NOW(3)) AS observed_latency_seconds
FROM payments
ORDER BY updated_at DESC
LIMIT 1;
