#!/usr/bin/env python3
"""
FinTech PSP sākotnējo datu ģenerators (PostgreSQL).
Izmanto ātro COPY protokolu un ielādē 500 000 konsistentu maksājumu + visas saistītās tabulas.
Atstāj kompaktu aktīvo rindu (~30 AUTHORIZED, ~45 PENDING_CLEARING, ~45 READY_FOR_PAYOUT),
lai regulārais ģenerators (03_regular_loader_fintech_pg.py) spētu izdzīt svaigus maksājumus
cauri visam dzīves ciklam līdz PAID_OUT 2–3 minūtēs.
"""

import argparse
import csv
import io
import os
import random
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP

import psycopg2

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

# ~2.6 KB fiksēts audita bloks, lai kopējais JSONB būtu ~2.8 KB (droši > 2 KB TOAST slieksnis)
AUDIT_PADDING = "A9F3C1E8B2D4_" * 200

CURRENCIES = ("EUR", "EUR", "EUR", "USD", "GBP")
SCHEMES = ("VISA", "MASTERCARD")
GW_PROVIDERS = ("Adyen", "Worldline", "CheckoutCom")
BIN_COUNTRIES = ("LV", "LT", "EE", "DE", "SE", "FI", "PL")
DECLINE_CODES = ("05_DO_NOT_HONOR", "51_INSUFFICIENT_FUNDS", "54_EXPIRED_CARD", "61_LIMIT_EXCEEDED")
MCC_CODES = ("5411", "5812", "5999", "4816", "5732")
ECI_FLAGS = ("05", "02", "07")


def build_gw_json(gw_tx_id: int, gw_status: str, card_scheme: str) -> str:
    """Ātri izveido derīgu ~2.8 KB JSON virkni bez dict serializācijas bremzēšanas."""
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
        f'"risk_score":{random.randint(1, 95)},'
        f'"iso8583_raw_hex":"GW_{gw_tx_id}_{AUDIT_PADDING}"}}'
    )


def copy_rows(cur, table_name: str, columns: list[str], rows: list[tuple]) -> None:
    """Ielādē rindu paketi PostgreSQL tabulā caur ātro COPY protokolu ar skaidru NULL '' apstrādi."""
    if not rows:
        return
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    for row in rows:
        writer.writerow(["" if v is None else v for v in row])
    buf.seek(0)
    cols_sql = ", ".join(columns)
    cur.copy_expert(
        f"COPY {table_name} ({cols_sql}) FROM STDIN WITH (FORMAT csv, NULL '')",
        buf,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="FinTech PSP sākotnējo datu ģenerators (PostgreSQL)")
    parser.add_argument("--payments", type=int, default=500_000, help="Maksājumu skaits (noklusējums: 500000)")
    parser.add_argument("--merchants", type=int, default=200, help="Tirgotāju skaits (noklusējums: 200)")
    parser.add_argument("--chunk-size", type=int, default=10_000, help="COPY paketes izmērs (noklusējums: 10000)")
    parser.add_argument("--days", type=int, default=30, help="Vēsturisko datu dziļums dienās (noklusējums: 30)")
    parser.add_argument("--seed", type=int, default=42, help="Random seed reproducējamībai")
    args = parser.parse_args()

    if args.payments < 200:
        raise ValueError("--payments jābūt vismaz 200.")

    random.seed(args.seed)
    t_start = time.time()

    if not PG_CONFIG["password"]:
        raise SystemExit("Iestatiet PG_PASSWORD vides mainīgo pirms palaišanas.")

    conn = psycopg2.connect(**PG_CONFIG)
    conn.autocommit = False
    cur = conn.cursor()

    now = datetime.now(timezone.utc).replace(microsecond=0)

    print("1. Iztīrām esošos datus (TRUNCATE)...")
    cur.execute("""
        TRUNCATE TABLE
            detailed_payment_settlements,
            mc_visa_settlement_lines,
            mc_visa_settlement_files,
            gw_transactions,
            payments,
            merchants
        RESTART IDENTITY CASCADE;
    """)
    conn.commit()

    # ------------------------------------------------------------------
    # 2. Tirgotāji (merchants)
    # ------------------------------------------------------------------
    print(f"2. Ielādējam {args.merchants} tirgotājus...")
    merchant_fees: dict[int, Decimal] = {}
    merchant_rows = []
    for m_id in range(1, args.merchants + 1):
        fee_pct = (Decimal(random.randint(110, 290)) / Decimal("10000")).quantize(D_QUANT_4)
        merchant_fees[m_id] = fee_pct
        merchant_rows.append((
            m_id,
            f"FinTech_Merchant_{m_id:04d}_SIA",
            random.choice(MCC_CODES),
            random.choice(BIN_COUNTRIES),
            str(fee_pct),
            (now - timedelta(days=random.randint(60, 720))).isoformat(),
        ))

    copy_rows(
        cur,
        "merchants",
        ["merchant_id", "merchant_name", "mcc_code", "country_code", "psp_fee_percent", "created_at"],
        merchant_rows,
    )
    conn.commit()

    # ------------------------------------------------------------------
    # 3. Iepriekš reģistrējam MC/Visa klīringa failu galvenes pa (datums, shēma, valūta)
    #    range(args.days + 1) nodrošina, ka neviens vēsturiskais datums neizraisa KeyError.
    # ------------------------------------------------------------------
    print(f"3. Sagatavojam MC/Visa klīringa failu struktūru ({args.days} dienām)...")
    file_lookup: dict[tuple, int] = {}
    file_received_ts: dict[int, datetime] = {}
    file_row_counters: dict[int, int] = {}
    file_header_rows = []
    file_seq = 1

    for d_offset in range(args.days + 1):
        settle_date = (now - timedelta(days=d_offset)).date()
        if d_offset == 0:
            # Šodienas faila saņemšanas laiks pirms 15 minūtēm (pēc READY_FOR_PAYOUT maksājumiem)
            received_ts = now - timedelta(minutes=15)
        else:
            received_ts = datetime(
                settle_date.year, settle_date.month, settle_date.day, 23, 30, 0, tzinfo=timezone.utc
            )
            if received_ts > now - timedelta(minutes=15):
                received_ts = now - timedelta(minutes=15)

        for scheme in SCHEMES:
            prefix = "MC_IPM" if scheme == "MASTERCARD" else "VISA_EP747"
            for curr in ("EUR", "USD", "GBP"):
                file_name = f"{prefix}_{settle_date.strftime('%Y%m%d')}_{curr}_001.dat"
                file_lookup[(settle_date, scheme, curr)] = file_seq
                file_received_ts[file_seq] = received_ts
                file_row_counters[file_seq] = 0
                file_header_rows.append((
                    file_seq,
                    file_name,
                    scheme,
                    settle_date.isoformat(),
                    curr,
                    0,
                    "0.00",
                    "0.0000",
                    "0.0000",
                    received_ts.isoformat(),
                ))
                file_seq += 1

    copy_rows(
        cur,
        "mc_visa_settlement_files",
        [
            "file_id", "file_name", "card_scheme", "settlement_date", "settlement_currency",
            "record_count", "total_gross_amount", "total_interchange_fee", "total_scheme_fee",
            "received_at",
        ],
        file_header_rows,
    )
    conn.commit()

    # ------------------------------------------------------------------
    # 4. Ģenerējam 500 000 maksājumus un atbilstošos ierakstus pa 10 000 pakām
    #    Pēdējie 120 ieraksti veido kompaktu aktīvo rindu (45 READY_FOR_PAYOUT,
    #    45 PENDING_CLEARING, 30 AUTHORIZED) ērtai Test 6 izpildei 2–3 minūtēs.
    # ------------------------------------------------------------------
    print(f"4. Ģenerējam un ielādējam {args.payments:,} maksājumus (paketes pa {args.chunk_size:,})...")
    payments_buf = []
    gw_buf = []
    lines_buf = []
    details_buf = []

    gw_seq = 10_000_000
    line_seq = 50_000_000
    detail_seq = 80_000_000

    total_gw = 0
    total_lines = 0
    total_details = 0

    max_seconds_back = args.days * 86_400
    hist_limit = args.payments - 120
    ready_limit = args.payments - 75
    pending_limit = args.payments - 30

    for i in range(1, args.payments + 1):
        payment_id = 1_000_000 + i
        merchant_id = random.randint(1, args.merchants)
        amount = (Decimal(random.randint(500, 120_000)) / Decimal("100")).quantize(D_QUANT_2)
        currency = random.choice(CURRENCIES)
        card_scheme = random.choice(SCHEMES)
        gw_provider = random.choice(GW_PROVIDERS)

        # 15% maksājumu ir 2 GW mēģinājumi (1. DECLINED, 2. gala statuss)
        attempts = 2 if random.random() < 0.15 else 1

        if i <= hist_limit:
            # Vēsturiskie maksājumi (vecāki par 2 stundām): 85% CAPTURED (PAID_OUT), 15% DECLINED
            final_status = "CAPTURED" if random.random() < 0.85 else "DECLINED"
            created_at = now - timedelta(seconds=random.randint(7_200, max_seconds_back))
            updated_at = created_at + timedelta(seconds=random.randint(attempts + 2, 45))
            stage = "HIST_PAID_OUT"
        elif i <= ready_limit:
            # 45 neseni CAPTURED maksājumi — jau iekļauti šodienas MC/Visa failā, gaida izmaksu
            final_status = "CAPTURED"
            created_at = now - timedelta(seconds=random.randint(3_600, 7_100))
            updated_at = created_at + timedelta(seconds=random.randint(attempts + 2, 30))
            stage = "READY_FOR_PAYOUT"
        elif i <= pending_limit:
            # 45 pavisam svaigi CAPTURED maksājumi — gaida nākamo MC/Visa klīringa failu
            final_status = "CAPTURED"
            created_at = now - timedelta(seconds=random.randint(900, 3_500))
            updated_at = created_at + timedelta(seconds=random.randint(attempts + 2, 20))
            stage = "PENDING_CLEARING"
        else:
            # 30 svaigi AUTHORIZED maksājumi — gaida CAPTURE/DECLINE statusa UPDATE (TOAST tests)
            final_status = "AUTHORIZED"
            created_at = now - timedelta(seconds=random.randint(60, 850))
            updated_at = created_at + timedelta(seconds=attempts)
            stage = "AUTHORIZED"

        payments_buf.append((
            payment_id,
            merchant_id,
            f"ORD-{payment_id}-{currency}",
            str(amount),
            currency,
            final_status,
            created_at.isoformat(),
            updated_at.isoformat(),
        ))

        captured_gw_id = None
        captured_arn = None

        for attempt in range(1, attempts + 1):
            gw_seq += 1
            total_gw += 1
            is_last = (attempt == attempts)
            gw_status = final_status if is_last else "DECLINED"
            arn = f"74{gw_seq:021d}" if gw_status == "CAPTURED" else None
            auth_code = f"A{random.randint(10000, 99999)}" if gw_status in ("AUTHORIZED", "CAPTURED") else None
            gw_created = created_at + timedelta(seconds=attempt)
            gw_updated = max(updated_at, gw_created) if is_last else gw_created

            gw_buf.append((
                gw_seq,
                payment_id,
                attempt,
                gw_provider,
                card_scheme,
                arn,
                auth_code,
                gw_status,
                build_gw_json(gw_seq, gw_status, card_scheme),
                gw_created.isoformat(),
                gw_updated.isoformat(),
            ))

            if gw_status == "CAPTURED":
                captured_gw_id = gw_seq
                captured_arn = arn

        # Katram CAPTURED maksājumam izveidojam 1:1 detailed_payment_settlements ierakstu
        if final_status == "CAPTURED" and captured_gw_id is not None:
            detail_seq += 1
            total_details += 1
            psp_fee = (amount * merchant_fees[merchant_id]).quantize(D_QUANT_4, rounding=ROUND_HALF_UP)

            if stage in ("HIST_PAID_OUT", "READY_FOR_PAYOUT"):
                if stage == "READY_FOR_PAYOUT":
                    settle_date = now.date()
                    payout_status = "READY_FOR_PAYOUT"
                else:
                    settle_date = min((updated_at + timedelta(days=1)).date(), now.date())
                    payout_status = "PAID_OUT"

                file_id = file_lookup[(settle_date, card_scheme, currency)]
                file_row_counters[file_id] += 1
                row_num = file_row_counters[file_id]
                f_received = file_received_ts[file_id]
                detail_updated = max(updated_at, f_received)

                interchange = (amount * INTERCHANGE_RATE).quantize(D_QUANT_4, rounding=ROUND_HALF_UP)
                scheme_fee = (amount * SCHEME_FEE_RATE).quantize(D_QUANT_4, rounding=ROUND_HALF_UP)
                net_amt = amount - interchange - scheme_fee - psp_fee

                line_seq += 1
                total_lines += 1

                lines_buf.append((
                    line_seq,
                    file_id,
                    row_num,
                    captured_arn,
                    card_scheme,
                    str(amount),
                    currency,
                    str(amount),
                    currency,
                    str(interchange),
                    str(scheme_fee),
                    f_received.isoformat(),
                ))

                details_buf.append((
                    detail_seq,
                    payment_id,
                    captured_gw_id,
                    file_id,
                    line_seq,
                    merchant_id,
                    currency,
                    str(amount),
                    str(interchange),
                    str(scheme_fee),
                    str(psp_fee),
                    str(net_amt),
                    payout_status,
                    updated_at.isoformat(),
                    detail_updated.isoformat(),
                ))
            else:
                # PENDING_CLEARING — gaida nākamo MC/Visa klīringa failu
                net_amt = amount - psp_fee
                details_buf.append((
                    detail_seq,
                    payment_id,
                    captured_gw_id,
                    None,
                    None,
                    merchant_id,
                    currency,
                    str(amount),
                    str(D_ZERO),
                    str(D_ZERO),
                    str(psp_fee),
                    str(net_amt),
                    "PENDING_CLEARING",
                    updated_at.isoformat(),
                    updated_at.isoformat(),
                ))

        if len(payments_buf) >= args.chunk_size or i == args.payments:
            copy_rows(
                cur,
                "payments",
                ["payment_id", "merchant_id", "order_ref", "amount", "currency", "status", "created_at", "updated_at"],
                payments_buf,
            )
            copy_rows(
                cur,
                "gw_transactions",
                [
                    "gw_tx_id", "payment_id", "attempt_no", "gateway_provider", "card_scheme",
                    "arn", "auth_code", "gw_status", "raw_response", "created_at", "updated_at",
                ],
                gw_buf,
            )
            copy_rows(
                cur,
                "mc_visa_settlement_lines",
                [
                    "line_id", "file_id", "row_num_in_file", "arn", "card_scheme",
                    "tx_amount", "tx_currency", "settlement_amount", "settlement_currency",
                    "interchange_fee", "scheme_fee", "ingested_at",
                ],
                lines_buf,
            )
            copy_rows(
                cur,
                "detailed_payment_settlements",
                [
                    "settlement_detail_id", "payment_id", "gw_tx_id", "settlement_file_id",
                    "settlement_line_id", "merchant_id", "currency", "gross_amount",
                    "interchange_fee", "scheme_fee", "psp_fee", "net_merchant_amount",
                    "payout_status", "created_at", "updated_at",
                ],
                details_buf,
            )
            conn.commit()
            payments_buf.clear()
            gw_buf.clear()
            lines_buf.clear()
            details_buf.clear()

            if i % 50_000 == 0 or i == args.payments:
                elapsed = time.time() - t_start
                print(
                    f"   Progress: {i:,} / {args.payments:,} payments | "
                    f"GW: {total_gw:,} | Clearing lines: {total_lines:,} | "
                    f"Details: {total_details:,} ({elapsed:.1f}s)"
                )

    # ------------------------------------------------------------------
    # 5. Atjaunojam MC/Visa failu galveņu kopsummas no faktiskajām rindām
    #    un izdzēšam tukšos failus (garantē 100% konsistenci!)
    # ------------------------------------------------------------------
    print("5. Aprēķinām precīzas MC/Visa failu kopsummas un tīrām tukšos failus...")
    cur.execute("""
        UPDATE mc_visa_settlement_files f
        SET record_count = agg.cnt,
            total_gross_amount = agg.sum_gross,
            total_interchange_fee = agg.sum_ic,
            total_scheme_fee = agg.sum_sf
        FROM (
            SELECT
                file_id,
                COUNT(*)::INT AS cnt,
                SUM(settlement_amount) AS sum_gross,
                SUM(interchange_fee) AS sum_ic,
                SUM(scheme_fee) AS sum_sf
            FROM mc_visa_settlement_lines
            GROUP BY file_id
        ) agg
        WHERE f.file_id = agg.file_id;
    """)
    cur.execute("DELETE FROM mc_visa_settlement_files WHERE record_count = 0;")
    cur.execute("SELECT COUNT(*) FROM mc_visa_settlement_files;")
    active_files = cur.fetchone()[0]
    conn.commit()

    cur.execute("""
        SELECT pg_size_pretty(pg_relation_size(reltoastrelid))
        FROM pg_class
        WHERE relname = 'gw_transactions';
    """)
    toast_size = cur.fetchone()[0]

    cur.close()
    conn.close()

    total_time = time.time() - t_start
    print("\n=== Sākotnējā ielāde pabeigta! ===")
    print(f"Kopējais laiks:               {total_time:.1f} sek")
    print(f"merchants:                    {args.merchants:,}")
    print(f"payments:                     {args.payments:,}")
    print(f"gw_transactions:              {total_gw:,} (TOAST izmērs: {toast_size})")
    print(f"mc_visa_settlement_files:     {active_files:,}")
    print(f"mc_visa_settlement_lines:     {total_lines:,}")
    print(f"detailed_payment_settlements: {total_details:,}")


if __name__ == "__main__":
    main()