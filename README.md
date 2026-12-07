# FinTech PSP datu konveijers

### PostgreSQL CDC → Apache Flink → StarRocks

Projekts demonstrē FinTech maksājumu datu replikācijas un analītikas
risinājumu: sešu savstarpēji saistītu PostgreSQL tabulu datu plūsmu uz
StarRocks, TOAST `JSONB` daļējo atjauninājumu apstrādi, dažādu JOIN
stratēģiju salīdzināšanu un asinhrona materializētā skata izmantošanu.

> **Rezultātu tvērums:** zemāk norādītie skaitļi ir saglabāti konkrētu
> eksperimentu un validācijas izpildes pierādījumos. Tie nav universāls
> veiktspējas solījums. Atsevišķi norādīts, kuri rezultāti ir izmērīti
> un kuriem nepieciešama atkārtota pārbaude pēc StarRocks vides
> atjaunošanas.

------------------------------------------------------------------------

## 1. Projekta mērķis

-   Izveidot CDC datu konveijeru no PostgreSQL uz StarRocks sešām
    FinTech PSP tabulām.
-   Apstrādāt aptuveni 500 000 maksājumu un turpmākās regulārās datu
    izmaiņas.
-   Saglabāt `gw_transactions.raw_response` JSON datus, arī tad, ja tiek
    atjauninātas citas kolonnas un PostgreSQL izmanto TOAST.
-   Salīdzināt `COLOCATE`, `BROADCAST` un `SHUFFLE` JOIN izpildes
    plānus.
-   Izveidot `mv_merchant_daily_clearing` un pārbaudīt Transparent Query
    Rewrite.
-   Sagatavot datu kvalitātes un konsistences pārbaudes.

## 2. Tehnoloģijas un vide

  Komponents                   Versija / konfigurācija
  ---------------------------- -------------------------
  PostgreSQL                   `benchmark_db` datubāze
  Apache Flink                 1.20.3
  Flink CDC                    3.5.0
  StarRocks                    4.1.7
  StarRocks Flink Connector    1.2.16
  Flink checkpoint intervāls   30 sekundes
  Flink checkpoint režīms      EXACTLY_ONCE
  Flink paralēlisms            1
  PostgreSQL publikācija       `fintech_cdc_pub`

## 3. Arhitektūra un datu modelis

Datu plūsma:

``` text
PostgreSQL (benchmark_db)
        |
        | PostgreSQL logical replication / CDC
        v
Apache Flink 1.20.3 + Flink CDC 3.5.0
        |
        | StarRocks Connector 1.2.16
        v
StarRocks 4.1.7 (fintech_dwh)
        |
        +--> JOIN analītika
        +--> mv_merchant_daily_clearing
        +--> datu kvalitātes pārbaudes
```

Projektā izmantotas sešas tabulas:

  -----------------------------------------------------------------------
  Tabula                              Loma
  ----------------------------------- -----------------------------------
  `merchants`                         Tirgotāju pamatinformācija

  `payments`                          Maksājumu pamatieraksti

  `gw_transactions`                   Maksājumu vārtejas mēģinājumi un
                                      `raw_response` JSONB

  `mc_visa_settlement_files`          Mastercard/Visa klīringa failu
                                      galvenes

  `mc_visa_settlement_lines`          Klīringa failu darījumu rindas

  `detailed_payment_settlements`      Maksājumu komisijas, neto summas un
                                      izmaksu statuss
  -----------------------------------------------------------------------

`payments`, `gw_transactions` un `detailed_payment_settlements`
StarRocks pusē projektētas kopīgai izvietošanai pēc `payment_id`,
izmantojot `fintech_payment_group` colocate grupu.
`mc_visa_settlement_lines` izmanto sadali pēc `arn` un mēneša partīcijas
pēc `ingested_at`.

## 4. PostgreSQL datu apjoms

Saglabātajā PostgreSQL validācijas momentuzņēmumā iegūti šādi rezultāti:

  Tabula                             Rindu skaits       Kontrolsumma
  -------------------------------- -------------- ------------------
  `merchants`                                 200             4.0563
  `payments`                              500 440     301 450 278.67
  `gw_transactions`                       575 555            650 670
  `mc_visa_settlement_files`                  245     256 364 364.56
  `mc_visa_settlement_lines`              425 352     256 364 364.56
  `detailed_payment_settlements`          425 387   250 022 748.0377

Kontrolsummas atspoguļo konkrētajā pārbaudē izmantotās tabulu summēšanas
izteiksmes. Tās izmantojamas kā šī momentuzņēmuma salīdzināšanas bāze.

## 5. Flink CDC un TOAST JSONB apstrāde

Flink SQL definē sešus PostgreSQL CDC avotus un StarRocks sink.
`gw_transactions` tabulai paredzēti divi sink ceļi:

-   `sr_gw_full` --- pilna ieraksta apstrāde, ietverot `raw_response`;
-   `sr_gw_partial` --- daļēja atjauninājuma apstrāde, neiekļaujot
    `raw_response`, lai citu kolonnu izmaiņu laikā saglabātu iepriekš
    ielādēto JSON saturu.

PostgreSQL tabulai saglabāta noklusētā `REPLICA IDENTITY`;
`REPLICA IDENTITY FULL` netika ieslēgts.

**CDC izpildes novērojumi:** tika sagatavotas avotu un sink definīcijas
un veikti sākotnējās ielādes mēģinājumi. Saglabātajos izpildes
pierādījumos redzamas Flink TaskManager atmiņas/GC un RPC timeout
problēmas, kā arī StarRocks backend/replica pieejamības kļūdas. Tādēļ
ilgstoša nepārtraukta CDC stabilitāte un pilna datu paritāte šajā
izpildes momentuzņēmumā nav apstiprināta.

Pēc pieciem regulārā ģeneratora cikliem saglabāts šāds salīdzinājums:

  Tabula                             PostgreSQL   StarRocks   Starpība (SR − PG)
  -------------------------------- ------------ ----------- --------------------
  `payments`                            500 440     500 240                 -200
  `gw_transactions`                     575 555     575 317                 -238
  `mc_visa_settlement_lines`            425 352     425 184                 -168
  `detailed_payment_settlements`        425 387     425 215                 -172

`merchants` un `mc_visa_settlement_files` rindu skaits šajā pārbaudē
sakrita. Četrām tabulām bija norādītās atšķirības, tāpēc 100%
replikācijas paritāte netika apstiprināta.

## 6. JOIN veiktspējas mērījumi

Tika izpildīti trīs `EXPLAIN ANALYZE` scenāriji StarRocks 4.1.7 vidē.
Saglabātie pilnie plāni atrodas `sql/03_explain_analyze_results.txt`.

  Scenārijs             TotalTime   ExecutionTime      Network
  ------------------- ----------- --------------- ------------
  3.1 `COLOCATE`          1.867 s         1.478 s     2.723 ms
  3.2 `BROADCAST`         3.746 s         1.570 s    33.966 ms
  3.3 `ARN SHUFFLE`       3.152 s         2.691 s   933.865 ms

### 6.1. COLOCATE JOIN

Trīs tabulu savienojumā (`payments`, `gw_transactions`,
`detailed_payment_settlements`) plānā redzami
`HASH_JOIN [COLOCATE, INNER JOIN]` operatori. Savienojumi pēc
`payment_id` izmanto kopīgo izvietojumu un tiem nav nepieciešama
starpmezglu shuffle pārdale.

### 6.2. BROADCAST JOIN

Mazās `merchants` un `mc_visa_settlement_files` tabulas tiek pievienotas
ar `BROADCAST` stratēģiju. Saglabātajā plānā redzami
`HASH_JOIN [BROADCAST, INNER JOIN]` un `EXCHANGE [BROADCAST]` operatori.

### 6.3. SHUFFLE JOIN pēc ARN

Savienojumam starp `gw_transactions` un `mc_visa_settlement_lines` pēc
sekundārās atslēgas `arn` plānā redzams
`HASH_JOIN [INNER JOIN, PARTITIONED]` un `EXCHANGE [SHUFFLE]` operatori.

Šajā izpildē `ARN SHUFFLE` tīkla laiks bija 933.865 ms, bet `COLOCATE`
scenārijā --- 2.723 ms. Šie vaicājumi veic atšķirīgu darbu un skenē
atšķirīgas tabulas, tādēļ šis ir konkrēto izpildes plānu novērojums,
nevis izolēts viena un tā paša vaicājuma veiktspējas tests.

**Izpildes vides ierobežojums:** saglabātajos plānos katram fragmentam
norādīts `BackendNum: 1`. Rezultāti pierāda izmantotās JOIN stratēģijas,
bet nav vairāku backend mezglu mērogošanas salīdzinājums.

## 7. Materialized View un Query Rewrite

Izveidots asinhronais materializētais skats
`mv_merchant_daily_clearing`, kas apvieno:

-   `payments`
-   `detailed_payment_settlements`
-   `gw_transactions`
-   `merchants`

Skats apkopo ikdienas norēķinu rādītājus tirgotāju, valūtas, karšu
shēmas un izmaksu statusa griezumā.

Klastera minimālā atļautā atsvaidzināšanas intervāla dēļ 30 sekunžu
prasība tika pielāgota uz 60 sekundēm:

``` sql
REFRESH ASYNC EVERY (INTERVAL 60 SECOND)
```

Tika izmantots `mv_rewrite_staleness_second = 60`.

Saglabātajā `EXPLAIN` plānā redzami šādi pierādījumi:

-   `TABLE: mv_merchant_daily_clearing`
-   `rollup: mv_merchant_daily_clearing`
-   `MaterializedView: true`

Tas apliecina, ka konkrētajā izpildē StarRocks optimizators veica
Transparent Query Rewrite uz materializēto skatu. Pilnais plāns
saglabāts `sql/04_mv_rewrite_result.txt`.

## 8. Datu kvalitātes un konsistences testi

Testu SQL ir pieejams `sql/03_joins_and_tests.sql`. Saglabātajā atskaitē
nav pilnu visu testu izpildes rezultātu, tādēļ zemāk norādīts
pierādījumu statuss, nevis pieņemts, ka visi testi ir izturēti.

  -----------------------------------------------------------------------
  Tests                   Pārbaude                Saglabātais rezultāts
  ----------------------- ----------------------- -----------------------
  1                       PostgreSQL un StarRocks Atšķirības četrās
                          rindu                   tabulās; pilna paritāte
                          skaita/kontrolsummu     nav sasniegta
                          paritāte                

  2                       TOAST `JSONB`           Gala rezultāts nav
                          saglabāšana pēc UPDATE  saglabāts

  3                       Klīringa failu galvenes Gala rezultāts nav
                          un rindu summu          saglabāts
                          atbilstība              

  4.1                     `CAPTURED` maksājumu un Gala rezultāts nav
                          settlement ierakstu     saglabāts
                          attiecība               

  4.2                     ARN, settlement line un Gala rezultāts nav
                          failu saišu integritāte saglabāts

  4.3                     Neto izmaksas           Gala rezultāts nav
                          matemātiskā bilance     saglabāts

  5                       JSON analītika:         Gala rezultāts nav
                          Approval Rate un        saglabāts
                          decline iemesli         

  6                       Maksājuma dzīves cikls  Skaitlisks mērījums nav
                          un end-to-end CDC       saglabāts
                          aizture                 
  -----------------------------------------------------------------------

End-to-end aizture netiek uzrādīta kā skaitlis, jo saglabātajos
pierādījumos nav pilna mērījuma starp avota izmaiņas laiku un pirmo
novērošanu StarRocks pusē.

## 9. Projekta failu struktūra

``` text
fintech_psp/
├── 01_pg_fintech_ddl.sql
├── 02_seed_fintech_pg.py
├── 03_regular_loader_fintech_pg.py
├── REPORT.md
└── sql/
    ├── 01_starrocks_ddl.sql
    ├── 02_flink_cdc_pipeline.sql
    ├── 03_joins_and_tests.sql
    ├── 03_explain_analyze_results.txt
    └── 04_mv_rewrite_result.txt
```

  --------------------------------------------------------------------------
  Fails                                  Apraksts
  -------------------------------------- -----------------------------------
  `01_pg_fintech_ddl.sql`                PostgreSQL avota tabulu DDL un
                                         publikācija

  `02_seed_fintech_pg.py`                Sākotnējo datu ģenerēšana

  `03_regular_loader_fintech_pg.py`      Regulāra datu un maksājumu dzīves
                                         cikla izmaiņu ģenerēšana

  `sql/01_starrocks_ddl.sql`             StarRocks tabulu un MV DDL

  `sql/02_flink_cdc_pipeline.sql`        Flink CDC avoti, sink un statement
                                         set

  `sql/03_joins_and_tests.sql`           JOIN vaicājumi un
                                         funkcionālie/konsistences testi

  `sql/03_explain_analyze_results.txt`   Saglabātie JOIN izpildes plāni

  `sql/04_mv_rewrite_result.txt`         Saglabātais MV Query Rewrite plāns

  `REPORT.md`                            Paplašināta tehniskā izpildes
                                         atskaite
  --------------------------------------------------------------------------

## 10. Palaišana

Python atkarība:

``` powershell
pip install psycopg2-binary
```

Paroles jāpadod caur vides mainīgajiem vai lokālo konfigurāciju. Reālas
paroles, piekļuves tokenus un citus noslēpumus nedrīkst ievietot Git
repozitorijā.

Pirms sākotnējā DDL vai sēklu skripta palaišanas pārbaudi tā saturu un
datubāzes mērķi: sākotnējais PostgreSQL DDL satur tabulu dzēšanas
komandas (`DROP TABLE`). Neizpildi to pret datubāzi, kurā atrodas
saglabājamie dati.

## 11. Secinājumi

Eksperimentu pierādījumos ir apstiprinātas trīs StarRocks JOIN
stratēģijas (`COLOCATE`, `BROADCAST`, `SHUFFLE`) un Transparent Query
Rewrite izmantošana uz `mv_merchant_daily_clearing`. Ir saglabāti arī
konkrētā PostgreSQL datu momentuzņēmuma apjomi un PostgreSQL/StarRocks
rindu skaitu salīdzinājums.

Vienlaikus saglabātie izpildes pierādījumi neapstiprina ilgstošu stabilu
CDC darbību, pilnu datu paritāti, visus sešus funkcionālos testus vai
skaitlisku end-to-end aizturi. Šie punkti ir atkārtoti jāpārbauda pēc
StarRocks vides atjaunošanas un CDC darba stabilizēšanas.

**Galvenie izmērītie veiktspējas rezultāti:** - `COLOCATE`: 1.867 s
kopējais laiks. - `BROADCAST`: 3.746 s kopējais laiks. - `ARN SHUFFLE`:
3.152 s kopējais laiks. - MV Query Rewrite: apstiprināts saglabātajā
`EXPLAIN` plānā.
