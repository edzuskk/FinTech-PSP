#!/usr/bin/env python3
"""
FinTech PSP regulārās ielādes un statusu dzīves cikla skripts (PostgreSQL).
Katrā ciklā ACID transakcijās veic:
  1. INSERT: Jauni AUTHORIZED maksājumi + 1..2 GW mēģinājumi ar ~2.8 KB JSONB TOAST.
  2. UPDATE (TOAST triggers!): AUTHORIZED -> CAPTURED / DECLINED, NEIZMAINOT raw_response!
  3. GROUPED CLEARING: Sagrupē PENDING_CLEARING maksājumus jaunos MC/Visa failos pa (shēmu, valūtu)
     un atjaunina detailed_payment_settlements -> READY_FOR_PAYOUT.
  4. PAYOUT: Pārslēdz READY_FOR_PAYOUT -> PAID_OUT.
"""

import argparse
import os
import random
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP

import psycopg2
from psycopg2.extras import execute_values

PG_CONFIG = {
    "host": os.getenv("PG_HOST", "localhost"),
    "port": int(os.getenv("PG_PORT", "5432")),
    "dbname": os.getenv("PG_DB", "benchmark_db"),
    "user": os.getenv("PG_USER", "postgres"),
    "password": os.getenv("PG_PASSWORD", ""),
}

D_ZERO = Decimal("0.0000")
D_QUANT_2 = Decimal("0.01")
D_QUANT_4 = Decimal("0.0001")
INTERCHANGE_RATE = Decimal("0.0030")
SCHEME_FEE_RATE = Decimal("0.0015")

AUDIT_PADDING = "B7E2D9C4F1A8_" * 200

CURRENCIES = ("EUR", "EUR", "EUR", "USD", "GBP")
SCHEMES = ("VISA", "MASTERCARD")
GW_PROVIDERS = ("Adyen", "Worldline", "CheckoutCom")
BIN_COUNTRIES = ("LV", "LT", "EE", "DE", "SE", "FI", "PL")
DECLINE_CODES = ("05_DO_NOT_HONOR", "51_INSUFFICIENT_FUNDS", "54_EXPIRED_CARD")
ECI_FLAGS = ("05", "02", "07")


def build_gw_json(gw_tx_id: int, gw_status: str, card_scheme: str) -> str:
    if gw_status == "DECLINED":
        decline_json = f'"{random.choice(DECLINE_CODES)}"'
        tds_status = "N"
    else:
        decline_json = "null"
        tds_status = "Y"

    return (
        f'{{"gw_tx_id":{gw_tx_id},'
        f'"scheme":"{card_scheme}",'
        f'"eci":"{random.choice(ECI_FLAGS)}",'
        f'"three_ds":{{"version":"2.2.0","status":"{tds_status}"}},'
        f'"bin_country":"{random.choice(BIN_COUNTRIES)}",'
        f'"decline_code":{decline_json},'
        f'"risk_score":{random.randint(1, 85)},'
        f'"iso8583_raw_hex":"LIVE_GW_{gw_tx_id}_{AUDIT_PADDING}"}}'
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="FinTech PSP regulārais datu un statusu atjauninājumu ģenerators")
    parser.add_argument("--interval", type=int, default=60, help="Cikla intervāls sekundēs (noklusējums: 60)")
    parser.add_argument("--new-payments", type=int, default=40, help="Jauni AUTHORIZED maksājumi ciklā")
    parser.add_argument("--capture-batch", type=int, default=45, help="AUTHORIZED maksājumu skaits apstrādei ciklā")
    parser.add_argument("--clearing-batch", type=int, default=60, help="PENDING_CLEARING skaits iekļaušanai MC/Visa failos")
    parser.add_argument("--payout-batch", type=int, default=60, help="READY_FOR_PAYOUT skaits izmaksai ciklā")
    parser.add_argument("--once", action="store_true", help="Izpildīt tikai vienu ciklu un beigt darbu")
    args = parser.parse_args()

    if not PG_CONFIG["password"]:
        raise SystemExit("Iestatiet PG_PASSWORD vides mainīgo pirms palaišanas.")

    conn = psycopg2.connect(**PG_CONFIG)
    conn.autocommit = False
    cur = conn.cursor()

    cur.execute("SELECT merchant_id, psp_fee_percent FROM merchants;")
    merchant_fees: dict[int, Decimal] = dict(cur.fetchall())
    merchant_ids = list(merchant_fees.keys())
    if not merchant_ids:
        raise RuntimeError("Tabula 'merchants' ir tukša! Vispirms palaidiet 02_seed_fintech_pg.py.")

    cur.execute("SELECT COALESCE(MAX(payment_id), 1000000) FROM payments;")
    next_payment_id = cur.fetchone()[0] + 1

    cur.execute("SELECT COALESCE(MAX(gw_tx_id), 10000000) FROM gw_transactions;")
    next_gw_id = cur.fetchone()[0] + 1

    cur.execute("SELECT COALESCE(MAX(file_id), 0) FROM mc_visa_settlement_files;")
    next_file_id = cur.fetchone()[0] + 1

    cur.execute("SELECT COALESCE(MAX(line_id), 50000000) FROM mc_visa_settlement_lines;")
    next_line_id = cur.fetchone()[0] + 1

    cur.execute("SELECT COALESCE(MAX(settlement_detail_id), 80000000) FROM detailed_payment_settlements;")
    next_detail_id = cur.fetchone()[0] + 1
    conn.commit()

    print(
        f"Startējam FinTech regulāro plūsmu (intervāls: {args.interval}s | "
        f"+{args.new_payments} payments/ciklā). Ctrl+C lai apturētu."
    )

    cycle_no = 0
    try:
        while True:
            cycle_no += 1
            now = datetime.now(timezone.utc).replace(microsecond=0)
            stage_cutoff = now - timedelta(seconds=args.interval)

            # ==================================================================
            # TX 1: Jauni AUTHORIZED maksājumi + 1..2 GW mēģinājumi ar TOAST JSONB
            # ==================================================================
            new_payments = []
            new_gws = []
            first_new_pid = next_payment_id
            for _ in range(args.new_payments):
                p_id = next_payment_id
                next_payment_id += 1

                m_id = random.choice(merchant_ids)
                amount = (Decimal(random.randint(1000, 95_000)) / Decimal("100")).quantize(D_QUANT_2)
                currency = random.choice(CURRENCIES)
                scheme = random.choice(SCHEMES)
                provider = random.choice(GW_PROVIDERS)

                new_payments.append((
                    p_id, m_id, f"ORD-{p_id}-{currency}", amount, currency, "AUTHORIZED", now, now
                ))

                attempts = 2 if random.random() < 0.15 else 1
                for att in range(1, attempts + 1):
                    g_id = next_gw_id
                    next_gw_id += 1
                    gw_st = "AUTHORIZED" if att == attempts else "DECLINED"
                    auth_code = f"A{random.randint(10000, 99999)}" if gw_st == "AUTHORIZED" else None
                    new_gws.append((
                        g_id, p_id, att, provider, scheme, None, auth_code, gw_st,
                        build_gw_json(g_id, gw_st, scheme), now, now
                    ))

            execute_values(cur, "INSERT INTO payments VALUES %s", new_payments)
            execute_values(cur, "INSERT INTO gw_transactions VALUES %s", new_gws)
            conn.commit()

            # ==================================================================
            # TX 2: Statusu UPDATE (AUTHORIZED -> CAPTURED / DECLINED)
            #       SVARĪGI: gw_transactions.raw_response NETIEK mainīts -> TOAST tests!
            # ==================================================================
            cur.execute(
                """
                SELECT p.payment_id, p.merchant_id, p.currency, p.amount, g.gw_tx_id
                FROM payments p
                JOIN gw_transactions g
                  ON g.payment_id = p.payment_id
                 AND g.gw_status = 'AUTHORIZED'
                WHERE p.status = 'AUTHORIZED'
                  AND p.created_at <= %s
                ORDER BY p.created_at ASC
                LIMIT %s
                FOR UPDATE OF p SKIP LOCKED;
                """,
                (stage_cutoff, args.capture_batch),
            )
            auth_rows = cur.fetchall()

            captured_cnt = 0
            declined_cnt = 0
            new_details = []

            for p_id, m_id, curr, amount, g_id in auth_rows:
                if random.random() < 0.85:
                    captured_cnt += 1
                    arn = f"74{g_id:021d}"

                    cur.execute(
                        "UPDATE payments SET status = 'CAPTURED', updated_at = %s WHERE payment_id = %s;",
                        (now, p_id),
                    )
                    # Neaiztiekam raw_response kolonnu -> PostgreSQL WAL sūta TOAST marķieri!
                    cur.execute(
                        """
                        UPDATE gw_transactions
                        SET gw_status = 'CAPTURED', arn = %s, updated_at = %s
                        WHERE gw_tx_id = %s;
                        """,
                        (arn, now, g_id),
                    )

                    psp_fee = (amount * merchant_fees[m_id]).quantize(D_QUANT_4, rounding=ROUND_HALF_UP)
                    net_prelim = amount - psp_fee
                    new_details.append((
                        next_detail_id, p_id, g_id, None, None, m_id, curr,
                        amount, D_ZERO, D_ZERO, psp_fee, net_prelim,
                        "PENDING_CLEARING", now, now
                    ))
                    next_detail_id += 1
                else:
                    declined_cnt += 1
                    cur.execute(
                        "UPDATE payments SET status = 'DECLINED', updated_at = %s WHERE payment_id = %s;",
                        (now, p_id),
                    )
                    cur.execute(
                        "UPDATE gw_transactions SET gw_status = 'DECLINED', updated_at = %s WHERE gw_tx_id = %s;",
                        (now, g_id),
                    )

            if new_details:
                execute_values(cur, "INSERT INTO detailed_payment_settlements VALUES %s", new_details)
            conn.commit()

            # ==================================================================
            # TX 3: MC / Visa klīringa failu pakete (grupē maksājumus vienā failā
            #       pa (card_scheme, currency)) + detailed_payment_settlements UPDATE
            # ==================================================================
            cur.execute(
                """
                SELECT
                    d.settlement_detail_id,
                    d.gross_amount,
                    d.psp_fee,
                    d.currency,
                    g.card_scheme,
                    g.arn
                FROM detailed_payment_settlements d
                JOIN gw_transactions g ON g.gw_tx_id = d.gw_tx_id
                WHERE d.payout_status = 'PENDING_CLEARING'
                  AND g.arn IS NOT NULL
                  AND d.created_at <= %s
                ORDER BY d.created_at ASC
                LIMIT %s
                FOR UPDATE OF d SKIP LOCKED;
                """,
                (stage_cutoff, args.clearing_batch),
            )
            pending_clearing = cur.fetchall()

            grouped_clearing = defaultdict(list)
            for row in pending_clearing:
                _, _, _, curr, scheme, _ = row
                grouped_clearing[(scheme, curr)].append(row)

            files_created = 0
            lines_created = 0

            for (scheme, curr), group_rows in grouped_clearing.items():
                f_id = next_file_id
                next_file_id += 1
                files_created += 1

                prefix = "MC_IPM" if scheme == "MASTERCARD" else "VISA_EP747"
                file_name = f"{prefix}_{now.strftime('%Y%m%d')}_{curr}_B{f_id:06d}.dat"

                file_gross = Decimal("0.00")
                file_ic = Decimal("0.0000")
                file_sf = Decimal("0.0000")

                line_inserts = []
                detail_updates = []

                for idx, (detail_id, gross_amt, psp_fee, _, _, arn) in enumerate(group_rows, start=1):
                    l_id = next_line_id
                    next_line_id += 1
                    lines_created += 1

                    ic_fee = (gross_amt * INTERCHANGE_RATE).quantize(D_QUANT_4, rounding=ROUND_HALF_UP)
                    sc_fee = (gross_amt * SCHEME_FEE_RATE).quantize(D_QUANT_4, rounding=ROUND_HALF_UP)
                    net_amt = gross_amt - ic_fee - sc_fee - psp_fee

                    file_gross += gross_amt
                    file_ic += ic_fee
                    file_sf += sc_fee

                    line_inserts.append((
                        l_id, f_id, idx, arn, scheme,
                        gross_amt, curr, gross_amt, curr,
                        ic_fee, sc_fee, now
                    ))
                    detail_updates.append((
                        f_id, l_id, ic_fee, sc_fee, net_amt, now, detail_id
                    ))

                cur.execute(
                    """
                    INSERT INTO mc_visa_settlement_files (
                        file_id, file_name, card_scheme, settlement_date, settlement_currency,
                        record_count, total_gross_amount, total_interchange_fee, total_scheme_fee,
                        received_at
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s);
                    """,
                    (
                        f_id, file_name, scheme, now.date(), curr,
                        len(group_rows), file_gross, file_ic, file_sf, now,
                    ),
                )

                execute_values(cur, "INSERT INTO mc_visa_settlement_lines VALUES %s", line_inserts)

                cur.executemany(
                    """
                    UPDATE detailed_payment_settlements
                    SET settlement_file_id = %s,
                        settlement_line_id = %s,
                        interchange_fee = %s,
                        scheme_fee = %s,
                        net_merchant_amount = %s,
                        payout_status = 'READY_FOR_PAYOUT',
                        updated_at = %s
                    WHERE settlement_detail_id = %s;
                    """,
                    detail_updates,
                )

            conn.commit()

            # ==================================================================
            # TX 4: Tirgotāju izmaksas (READY_FOR_PAYOUT -> PAID_OUT)
            # ==================================================================
            cur.execute(
                """
                WITH target AS (
                    SELECT settlement_detail_id
                    FROM detailed_payment_settlements
                    WHERE payout_status = 'READY_FOR_PAYOUT'
                      AND updated_at <= %s
                    ORDER BY created_at ASC
                    LIMIT %s
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE detailed_payment_settlements d
                SET payout_status = 'PAID_OUT', updated_at = %s
                FROM target
                WHERE d.settlement_detail_id = target.settlement_detail_id;
                """,
                (stage_cutoff, args.payout_batch, now),
            )
            paid_out_cnt = cur.rowcount
            conn.commit()

            print(
                f"[Cikls #{cycle_no} | {now.strftime('%H:%M:%S')}] "
                f"+{len(new_payments)} payments (no ID {first_new_pid}, +{len(new_gws)} GW) | "
                f"UPD: {captured_cnt} CAPTURED, {declined_cnt} DECLINED | "
                f"MC/Visa faili: +{files_created} ({lines_created} rindas) | "
                f"PAID_OUT: {paid_out_cnt}"
            )

            if args.once:
                break
            time.sleep(args.interval)

    except KeyboardInterrupt:
        print("\nRegulārā plūsma apturēta.")
    finally:
        cur.close()
        conn.close()


if __name__ == "__main__":
    main()