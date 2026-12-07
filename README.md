
# FinTech PSP — PostgreSQL CDC → Flink → StarRocks

## Projekta apraksts

Projekta mērķis ir izveidot FinTech maksājumu datu apstrādes un analītikas risinājumu, izmantojot PostgreSQL kā datu avotu, Apache Flink CDC datu izmaiņu uztveršanai un StarRocks kā analītisko datu noliktavu.

Risinājumā tiek ģenerēti maksājumu, maksājumu vārteju un norēķinu dati, nodrošināta to pārraide uz StarRocks un veikta datu kvalitātes, konsekvences un JOIN vaicājumu veiktspējas pārbaude.

## Tehnoloģijas

- PostgreSQL / TimescaleDB: datu avots
- Apache Flink: 1.20.3
- Flink CDC: 3.5.0
- StarRocks: 4.1.7-b81ff9c
- StarRocks Connector: 1.2.16
- Python: datu ģenerēšanai un regulārai ielādei

## Projekta struktūra

```text
fintech_psp/
│
├── 01_pg_fintech_ddl.sql
├── 02_seed_fintech_pg.py
├── 03_regular_loader_fintech_pg.py
├── README.md
├── REPORT.md
│
└── sql/
    ├── 01_starrocks_ddl.sql
    ├── 02_flink_cdc_pipeline.sql
    ├── 03_joins_and_tests.sql
    └── 04_postgres_validation.sql
```

## Datu avota tabulas

Projektā tiek izmantotas sešas PostgreSQL tabulas:

1. `merchants`
2. `payments`
3. `gw_transactions`
4. `mc_visa_settlement_files`
5. `mc_visa_settlement_lines`
6. `detailed_payment_settlements`

## Failu apraksts

| Fails | Apraksts |
|---|---|
| `01_pg_fintech_ddl.sql` | PostgreSQL tabulu, indeksu un CDC publikācijas izveide |
| `02_seed_fintech_pg.py` | Sākotnējās datu kopas ģenerēšana |
| `03_regular_loader_fintech_pg.py` | Regulāra datu ielāde un maksājumu dzīves cikla atjaunināšana |
| `sql/01_starrocks_ddl.sql` | StarRocks tabulu un materializētā skata izveide |
| `sql/02_flink_cdc_pipeline.sql` | Flink CDC avotu un StarRocks sinku konfigurācija |
| `sql/03_joins_and_tests.sql` | StarRocks JOIN, JSON analītika un datu konsekvences pārbaudes |
| `sql/04_postgres_validation.sql` | PostgreSQL avota datu un CDC konfigurācijas validācija |
| `REPORT.md` | Projekta tehniskais apraksts, rezultāti un ierobežojumi |

## PostgreSQL savienojuma konfigurācija

Python skripti pēc noklusējuma izmanto:

- Host: `localhost`
- Port: `5432`
- Database: `benchmark_db`
- User: `postgres`
- Password: vides mainīgais `PG_PASSWORD`

PowerShell piemērs:

```powershell
$env:PG_HOST = "localhost"
$env:PG_PORT = "5432"
$env:PG_DB = "benchmark_db"
$env:PG_USER = "postgres"
$env:PG_PASSWORD = "<your-local-password>"
```

## Flink CDC konfigurācija

Flink SQL failā `sql/02_flink_cdc_pipeline.sql` PostgreSQL paroles vietturis ir:

```text
__PG_PASSWORD__
```

Pirms izpildes tas jāaizstāj ar lokālās PostgreSQL vides paroli. Aizpildītu failu ar reālu paroli nedrīkst ievietot publiskajā repozitorijā.

Flink konteineru tīklā izmantotie savienojumi:

- PostgreSQL SQL ports: `timescaledb:5432`
- StarRocks SQL ports: `starrocks:9030`
- StarRocks Stream Load adrese: `starrocks:8080`

Šīs adreses ir atkarīgas no Docker tīkla un attiecīgajā vidē izveidotajiem servisu nosaukumiem.

## Ieteicamā izpildes secība

1. Izveidot PostgreSQL datubāzes shēmu ar `01_pg_fintech_ddl.sql`.
2. Ģenerēt sākotnējo datu kopu ar `02_seed_fintech_pg.py`.
3. Pārbaudīt PostgreSQL datus ar `sql/04_postgres_validation.sql`.
4. Izveidot StarRocks tabulas ar `sql/01_starrocks_ddl.sql`.
5. Konfigurēt un palaist Flink CDC plūsmu ar `sql/02_flink_cdc_pipeline.sql`.
6. Pārbaudīt StarRocks datus ar `sql/03_joins_and_tests.sql`.
7. Veikt papildu datu ielādi un statusu dzīves cikla pārbaudi ar `03_regular_loader_fintech_pg.py`.
8. Dokumentēt iegūtos rezultātus `REPORT.md`.

## Pašreizējais validācijas statuss

PostgreSQL datu ģenerēšana un avota datu validācija ir veikta.

StarRocks pašreizējā instancē iepriekš tika konstatētas nepieejamas replikas vairākām tabulām. Tādēļ pilnīga PostgreSQL un StarRocks datu paritāte jāapstiprina pēc StarRocks atjaunošanas un atkārtotas CDC pārbaudes.

Vēsturiskie veiktspējas un materializētā skata rezultāti ir aprakstīti `REPORT.md`. Tie nav uzskatāmi par atkārtoti apstiprinātiem pašreizējā StarRocks instancē.

## Drošība

- Neiekļaut publiskajā repozitorijā reālas datubāzu paroles.
- Neiekļaut `.env` failus.
- Neiekļaut Flink checkpoint un runtime datus.
- Neiekļaut datubāzu datu direktorijas vai rezerves kopijas.
- Pirms publicēšanas pārbaudīt visus konfigurācijas failus.
