# FinTech PSP — PostgreSQL CDC, Flink un StarRocks

## 1. Projekta mērķis

Projekta mērķis ir izveidot maksājumu apstrādes un norēķinu datu plūsmu, kurā PostgreSQL kalpo kā transakciju datubāze, Apache Flink ar Flink CDC uztver datu izmaiņas, bet StarRocks nodrošina analītisko glabāšanu un vaicājumus.

Risinājumā modelētas sešas savstarpēji saistītas PSP/acquiring datu tabulas. Tiek ģenerēti sākotnējie dati, simulēta regulāra maksājumu dzīves cikla apstrāde, pārbaudīta PostgreSQL JSONB/TOAST uzvedība, sagatavota CDC plūsma, salīdzinātas JOIN stratēģijas un izveidots materializētais skats.

## 2. Arhitektūra

```text
02_seed_fintech_pg.py
        |
        v
PostgreSQL / benchmark_db
        |
        +-- 6 tabulas
        +-- JSONB raw_response (TOAST scenārijs)
        +-- fintech_cdc_pub
        +-- 6 logical replication slots
        |
        v
Apache Flink 1.20.3 + Flink CDC 3.5.0
        |
        +-- sākotnējā nolasīšana
        +-- CDC izmaiņas
        +-- TOAST partial-update apstrādes atzars
        |
        v
StarRocks 4.1.7 / fintech_dwh
        |
        +-- 6 mērķa tabulas
        +-- COLOCATE / BROADCAST / SHUFFLE vaicājumi
        +-- mv_merchant_daily_clearing
```

Kafka šajā risinājumā netiek izmantots.

## 3. Tehnoloģijas

| Komponents | Izmantotā versija vai konfigurācija |
|---|---|
| PostgreSQL | Datubāze `benchmark_db` |
| PostgreSQL konteiners | `timescaledb` |
| Apache Flink | 1.20.3 |
| Flink CDC | 3.5.0 |
| StarRocks | 4.1.7 |
| StarRocks Flink Connector | 1.2.16 |
| Python | 3.x |
| PostgreSQL Python draiveris | psycopg2-binary |

## 4. Repozitorija struktūra

```text
FinTech-PSP/
├── README.md
├── requirements.txt
├── 01_pg_fintech_ddl.sql
├── 02_seed_fintech_pg.py
├── 03_regular_loader_fintech_pg.py
└── sql/
    ├── 01_starrocks_ddl.sql
    ├── 02_flink_cdc_pipeline.sql
    ├── 03_joins_and_tests.sql
    └── 04_postgres_validation.sql
```

| Fails | Pielietojums |
|---|---|
| `01_pg_fintech_ddl.sql` | PostgreSQL avota shēma, indeksi un CDC publikācija |
| `02_seed_fintech_pg.py` | Sākotnējo testa datu ģenerēšana un ielāde ar COPY |
| `03_regular_loader_fintech_pg.py` | Regulāra jaunu maksājumu un statusu dzīves cikla simulācija |
| `sql/01_starrocks_ddl.sql` | StarRocks datubāze, sešas tabulas un materializētais skats |
| `sql/02_flink_cdc_pipeline.sql` | Flink CDC avoti, StarRocks sink un Statement Set |
| `sql/03_joins_and_tests.sql` | JOIN eksperimenti, MV plāna un datu kvalitātes pārbaudes |
| `sql/04_postgres_validation.sql` | PostgreSQL avota datu, TOAST un replikācijas validācija |
| `requirements.txt` | Python atkarības |

## 5. Datu modelis

PostgreSQL pusē ir sešas tabulas:

1. `merchants` — tirgotāju dimensija un PSP komisijas likme.
2. `payments` — maksājumu pamatinformācija un statuss.
3. `gw_transactions` — maksājumu vārtejas mēģinājumi, ARN un JSONB atbilde.
4. `mc_visa_settlement_files` — Mastercard/Visa norēķinu failu galvenes.
5. `mc_visa_settlement_lines` — norēķinu failu detalizētās rindas.
6. `detailed_payment_settlements` — detalizētais norēķins, komisijas un izmaksas statuss.

Sākotnējā datu ģeneratora noklusētie parametri ir 500 000 maksājumu, 200 tirgotāji, 10 000 rindu COPY pakete un 30 dienu vēsturisko datu periods. Gateway mēģinājumu skaits var pārsniegt maksājumu skaitu, jo daļai maksājumu tiek ģenerēti divi mēģinājumi.

## 6. PostgreSQL datu apjoma mērījumi

### 6.1. Saglabātais validācijas momentuzņēmums

Tālāk redzamie skaitļi ir saglabāts PostgreSQL validācijas momentuzņēmums. Tie nav apgalvojums par pašreizējo dzīvo datubāzes stāvokli.

| Tabula | Rindu skaits | Kontrolsumma |
|---|---:|---:|
| merchants | 200 | 4.0563 |
| payments | 500 567 | 301 501 557.2400 |
| gw_transactions | 575 680 | 650 793.0000 |
| mc_visa_settlement_files | 407 | 256 409 765.4900 |
| mc_visa_settlement_lines | 425 461 | 256 409 765.4900 |
| detailed_payment_settlements | 425 496 | 250 067 702.7243 |

Kontrolsummas aprēķinātas atbilstoši tabulu validācijas SQL:
- merchants — `SUM(psp_fee_percent)`;
- payments — `SUM(amount)`;
- gw_transactions — `SUM(attempt_no)`;
- settlement files — `SUM(total_gross_amount)`;
- settlement lines — `SUM(settlement_amount)`;
- detailed settlements — `SUM(net_merchant_amount)`.

### 6.2. Atsevišķs regulārās ielādes momentuzņēmums

Citā iepriekšējā izpildes posmā tika fiksēti šādi rādītāji. Šis ir atsevišķs momentuzņēmums, tāpēc to nedrīkst tieši salīdzināt ar 6.1. sadaļas skaitļiem kā vienu un to pašu datubāzes stāvokli.

| Rādītājs | Rezultāts |
|---|---:|
| merchants | 200 |
| payments | 500 040 |
| gw_transactions | 575 088 |
| mc_visa_settlement_files | 186 |
| mc_visa_settlement_lines | 425 036 |
| detailed_payment_settlements | 425 059 |

Maksājumu statusu sadalījums šajā izpildē:

| Maksājuma statuss | Rindu skaits |
|---|---:|
| AUTHORIZED | 25 |
| CAPTURED | 425 059 |
| DECLINED | 74 956 |

Norēķinu izmaksu statusu sadalījums:

| Izmaksas statuss | Rindu skaits |
|---|---:|
| PAID_OUT | 424 991 |
| PENDING_CLEARING | 23 |
| READY_FOR_PAYOUT | 45 |

### 6.3. JSONB un TOAST

`gw_transactions.raw_response` satur lielu JSONB audita atbildi. PostgreSQL shēmā kolonnai iestatīts `STORAGE EXTERNAL`, lai TOAST scenārijā vērtība tiktu glabāta ārpus galvenās tabulas rindas.

Iepriekšējā mērījumā `raw_response` TOAST datu apjoms bija aptuveni **1 685 MB**. Tas ir konkrēta izpildes momentuzņēmuma rezultāts, nevis garantēts izmērs katrā palaišanas reizē.

Sākotnējais un regulārais ģenerators izmanto JSON lauku `iso8583_payload`; tas ir teksta audita saturs, nevis validēta heksadecimāla virkne.

## 7. StarRocks datu glabāšanas konfigurācija

StarRocks mērķa datubāze ir `fintech_dwh`. Tajā izveidotas sešas tabulas, kas atbilst PostgreSQL datu modelim.

Svarīgākie konfigurācijas elementi:
- Primary Key tabulas atjaunināmu datu glabāšanai.
- `fintech_payment_group` colocate grupa maksājumu, Gateway un detalizēto norēķinu tabulām.
- HASH distribūcija ar astoņiem bucket šīm lielajām saistītajām tabulām.
- Norēķinu rindu tabulas mēneša partīcijas pēc `ingested_at`.
- JSON datu glabāšana `gw_transactions.raw_response`.
- Vienas replikas konfigurācija testa vidē (`replication_num = 1)).

## 8. JOIN veiktspējas eksperimenti

Projektā saglabāti trīs StarRocks JOIN eksperimentu mērījumi.

| JOIN stratēģija | Kopējais laiks | Izpildes laiks | Tīkla laiks |
|---|---:|---:|---:|
| COLOCATE | 2.592 s | 1.969 s | 1.272 ms |
| BROADCAST | 15.889 s | 11.312 s | 30.182 ms |
| SHUFFLE | 7.405 s | 5.015 s | 833.181 ms |

Šie ir konkrētu izpildes plānu novērotie rezultāti. Tā kā vaicājumi un to apstrādātais datu apjoms nav pilnīgi identiski, tos nedrīkst interpretēt kā kontrolētu viena un tā paša vaicājuma veiktspējas salīdzinājumu. Rezultāti raksturo konkrēto testa vidi un tās brīža noslodzi.

JOIN vaicājumi atrodas `sql/03_joins_and_tests.sql`.

## 9. Materializētais skats

Izveidots asinhronais materializētais skats `mv_merchant_daily_clearing`.

| Parametrs | Vērtība |
|---|---|
| Atsvaidzināšana | ASYNC |
| Intervāls | 1 minūte |
| `mv_rewrite_staleness_second` | 60 |
| Agregācijas dimensijas | Diena, tirgotājs, valūta, karšu shēma, izmaksas statuss |

Saglabātajā EXPLAIN rezultātā bija redzami:
- `TABLE: mv_merchant_daily_clearing`;
- `rollup: mv_merchant_daily_clearing`;
- `MaterializedView: true`.

Tas ir pierādījums, ka konkrētajā pārbaudītajā vaicājumā StarRocks izmantoja materializētā skata query rewrite.

## 10. CDC konfigurācija un faktiskā pārbaudes situācija

Flink CDC avota pusē definētas sešas PostgreSQL tabulas un atsevišķi loģiskās replikācijas sloti:

- `fintech_merchants_slot`;
- `fintech_payments_slot`;
- `fintech_gw_transactions_slot`;
- `fintech_settlement_files_slot`;
- `fintech_settlement_lines_slot`;
- `fintech_payment_settlements_slot`.

Publikācijas nosaukums ir `fintech_cdc_pub`.

Flink konfigurācija:
- checkpoint intervāls — 30 sekundes;
- checkpoint režīms — EXACTLY_ONCE;
- paralēlisms — 1;
- PostgreSQL CDC avots — `benchmark_db`;
- StarRocks mērķis — `fintech_dwh`;
- sink buferis — līdz 64 000 rindām;
- sink flush intervāls — 3 000 ms.

Gateway tabulai paredzēti divi sink atzari:
- pilnais ieraksts, kurā tiek nodots arī `raw_response`;
- partial update atzars TOAST gadījumiem, kuros Debezium norāda, ka iepriekšējā TOAST vērtība nav pieejama.

**Piegādes semantika:** Flink checkpoint režīms EXACTLY_ONCE nav tas pats, kas end-to-end EXACTLY_ONCE piegāde. Pašreizējā StarRocks sink konfigurācijā nav ieslēgta sink EXACTLY_ONCE semantika, tādēļ dokumentācijā sink piegāde jāuzskata par at-least-once.

**Pārbaudes ierobežojums:** saglabātajos izpildes pierādījumos ir StarRocks backend/replica pieejamības kļūdas un CDC darba pārtraukums. Vienā iepriekšējā replikācijas slotu pārbaudē sloti bija neaktīvi. Tādēļ nav pamata apgalvot, ka nepārtraukta CDC plūsma un pilna PostgreSQL/StarRocks datu paritāte ir galīgi pierādīta.

## 11. Datu kvalitātes un konsekvences pārbaudes

`sql/04_postgres_validation.sql` pārbauda PostgreSQL avota pusi:
- sešu tabulu rindu skaitu un kontrolsummas;
- JSONB lauka esamību un izmēru;
- norēķinu failu rindu skaitu;
- norēķinu failu summu atbilstību;
- maksājumu un detalizēto norēķinu atbilstību;
- norēķinu matemātiku;
- maksājuma dzīves cikla novērošanu;
- CDC publikāciju un loģiskās replikācijas slotus.

`sql/03_joins_and_tests.sql` pārbauda StarRocks pusi:
- sešu tabulu rindu skaitu un kontrolsummas;
- JSON lauku kvalitāti;
- failu galveņu un rindu summu atbilstību;
- maksājumu un detalizēto norēķinu atbilstību;
- ARN un norēķinu failu saišu pareizību;
- norēķinu matemātiku;
- JSON analītikas vaicājumus;
- maksājuma dzīves ciklu un novēroto atjaunināšanas aizturi.

Agrākā PostgreSQL avota validācijas izpildē tika fiksētas nulles neatbilstības pārbaudītajās datu konsekvences pārbaudēs. Šis rezultāts attiecas uz konkrēto PostgreSQL momentuzņēmumu; tas pats par sevi nepierāda PostgreSQL un StarRocks savstarpēju paritāti.

## 12. Palaišanas secība

1. Sagatavot PostgreSQL datubāzi `benchmark_db` un pārliecināties, ka `wal_level = logical`.
2. Izpildīt `01_pg_fintech_ddl.sql` tukšā vai apzināti pārveidojamā testa datubāzē.
3. Instalēt Python atkarību: `pip install -r requirements.txt`.
4. Iestatīt `PG_PASSWORD` vides mainīgo un palaist `02_seed_fintech_pg.py`.
5. Pēc sākotnējās ielādes, ja nepieciešams, palaist `03_regular_loader_fintech_pg.py`.
6. Izpildīt `sql/01_starrocks_ddl.sql` StarRocks vidē.
7. Aizvietot `sql/02_flink_cdc_pipeline.sql` avota paroles vietturi `__PG_PASSWORD__` ar lokālo PostgreSQL paroli un pārbaudīt Docker tīkla nosaukumu.
8. Palaist Flink CDC SQL un pārbaudīt Flink darbu, StarRocks sink statusu un PostgreSQL replication slotus.
9. Izpildīt `sql/04_postgres_validation.sql` un `sql/03_joins_and_tests.sql`, saglabājot faktiskos rezultātus.

## 13. Drošības un datu saglabāšanas brīdinājumi

- `01_pg_fintech_ddl.sql` satur `DROP TABLE ... CASCADE` un `DROP PUBLICATION`. To nedrīkst palaist datubāzē ar datiem, kurus nepieciešams saglabāt.
- `02_seed_fintech_pg.py` sākumā izpilda `TRUNCATE TABLE ... RESTART IDENTITY CASCADE`. Tas izdzēš esošos datus visās sešās projekta tabulās un ģenerē tos no jauna.
- Paroles jānodod ar vides mainīgajiem vai lokālu konfigurāciju; reālas paroles nedrīkst ievietot GitHub repozitorijā.
- StarRocks sink savienojuma hostname un paroles jāpielāgo konkrētajai Docker videi.

## 14. Secinājumi un ierobežojumi

Projektā izveidots sešu tabulu FinTech maksājumu un norēķinu datu modelis, sākotnējo un regulāro datu ģenerēšanas skripti, PostgreSQL validācijas vaicājumi, Flink CDC plūsmas definīcija un StarRocks analītiskā shēma.

Veiktspējas eksperimentos iegūti COLOCATE, BROADCAST un SHUFFLE mērījumi. Izveidots asinhronais `mv_merchant_daily_clearing`, un saglabātais EXPLAIN plāns apstiprina materializētā skata izmantošanu konkrētā vaicājumā.

CDC konfigurācija ir sagatavota, taču saglabātie backend/replica pieejamības traucējumi neļauj apgalvot, ka ilgstoša CDC darbība un pilna datu paritāte ir galīgi apstiprināta. Šis ierobežojums ir jāņem vērā, vērtējot gala rezultātu.
