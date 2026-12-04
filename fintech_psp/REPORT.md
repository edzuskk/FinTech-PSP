# FinTech PSP: PostgreSQL CDC → Flink → StarRocks

## 1. Projekta mērķis

Projekta mērķis ir izveidot datu replikācijas un analītikas risinājumu FinTech maksājumu apstrādes videi. Risinājums nodrošina datu izmaiņu pārraidi no PostgreSQL uz StarRocks, izmantojot Apache Flink un Flink CDC tehnoloģijas.

Projekta ietvaros tiek aplūkota sākotnējā datu ielāde, nepārtraukta datu izmaiņu apstrāde, datu konsekvences pārbaude, dažādas JOIN izpildes stratēģijas un materializētā skata izmantošana analītiskajos vaicājumos.

## 2. Sistēmas arhitektūra

Datu plūsma ir organizēta šādi:

```text
PostgreSQL (benchmark_db)
        |
        | PostgreSQL CDC
        v
Apache Flink 1.20.3
        |
        | StarRocks Connector 1.2.16
        v
StarRocks 4.1.7 (fintech_dwh)
```

Projektā izmantotas šādas tehnoloģijas un komponentes:

- PostgreSQL / TimescaleDB datubāzes konteiners: `timescaledb`
- PostgreSQL datubāze: `benchmark_db`
- Apache Flink: `1.20.3`
- Flink CDC: `3.5.0`
- StarRocks Connector: `1.2.16`
- StarRocks: `4.1.7-b81ff9c`
- StarRocks datubāze: `fintech_dwh`

PostgreSQL tiek izmantots kā datu avots, Flink nodrošina datu izmaiņu apstrādi, savukārt StarRocks kalpo kā analītisko datu glabāšanas sistēma.

## 3. Datu kopas struktūra

CDC plūsmā iekļautas sešas PostgreSQL tabulas:

1. `merchants` — informācija par tirgotājiem.
2. `payments` — maksājumu pamatdati.
3. `gw_transactions` — maksājumu vārtejas transakciju dati.
4. `mc_visa_settlement_files` — norēķinu failu informācija.
5. `mc_visa_settlement_lines` — norēķinu failu detalizētās rindas.
6. `detailed_payment_settlements` — detalizēta informācija par maksājumu norēķiniem.

Šīs tabulas veido datu kopu, kas ļauj analizēt maksājumu apstrādi, norēķinus, komisijas maksas un izmaksu statusus.

## 4. Sākotnējā datu ielāde

Lai samazinātu lokālās izpildvides atmiņas noslodzi, sākotnējā datu ielāde tika sadalīta divos posmos.

**1. posms:**
- `merchants`
- `payments`
- `gw_transactions`

**2. posms:**
- `mc_visa_settlement_files`
- `mc_visa_settlement_lines`
- `detailed_payment_settlements`

Lielajām tabulām tika izmantoti inkrementālā snapshot iestatījumi:

```sql
'scan.incremental.snapshot.enabled' = 'true'
'scan.incremental.snapshot.chunk.size' = '4096'
```

Flink checkpoint intervāls tika konfigurēts uz `30s`.

Šāda pieeja ļauj sadalīt sākotnējās datu ielādes slodzi un samazināt vienlaicīgi apstrādājamo datu apjomu.

## 5. Flink darbu izpilde

Pēdējā fiksētajā pārbaudē abi Flink CDC darbi bija stāvoklī `RUNNING`.

| Ielādes posms | Flink Job ID | Fiksētais stāvoklis |
|---|---|---|
| 1. posms | `227e28ac6cad491b1f24a842702d6f67` | RUNNING |
| 2. posms | `4eeb24f9fcb744d7d39946bb14934307` | RUNNING |

Norādītie Job ID un stāvokļi atspoguļo pēdējo fiksēto pārbaudi. Tie nav pašreizējā brīža izpildes statusa apliecinājums.

## 6. Datu apjoma un kontrolsummu salīdzinājums

Lai novērtētu datu pārneses korektumu, PostgreSQL un StarRocks tika salīdzināts ierakstu skaits un izvēlēto skaitlisko kolonnu kontrolsummas.

| Tabula | PostgreSQL rindas | StarRocks rindas | PostgreSQL kontrolsumma | StarRocks kontrolsumma |
|---|---:|---:|---:|---:|
| `merchants` | jāiegūst | jāiegūst | jāiegūst | jāiegūst |
| `payments` | jāiegūst | jāiegūst | jāiegūst | jāiegūst |
| `gw_transactions` | jāiegūst | jāiegūst | jāiegūst | jāiegūst |
| `mc_visa_settlement_files` | jāiegūst | jāiegūst | jāiegūst | jāiegūst |
| `mc_visa_settlement_lines` | jāiegūst | jāiegūst | jāiegūst | jāiegūst |
| `detailed_payment_settlements` | jāiegūst | jāiegūst | jāiegūst | jāiegūst |

Iepriekš fiksētās kontrolsummas (200 merchants, 500 200 payments, 575 269 gateway transakcijas, 210 faili, 425 147 settlement rindas un 425 185 detalizētie norēķini) nav pietiekams pierādījums abu datubāzu savstarpējai sakritībai, jo atskaitē nav saglabāti atsevišķi PostgreSQL un StarRocks rezultāti. Šīs vērtības netiek pasniegtas kā pabeigta piecu ģeneratora ciklu salīdzināšana.

Kontrolsummu aprēķinos izmantotās kolonnas:

| Tabula | Kontrolsummas kolonna |
|---|---|
| `merchants` | `psp_fee_percent` |
| `payments` | `amount` |
| `gw_transactions` | `attempt_no` |
| `mc_visa_settlement_files` | `total_gross_amount` |
| `mc_visa_settlement_lines` | `settlement_amount` |
| `detailed_payment_settlements` | `net_merchant_amount` |

Salīdzinājums būs pabeigts tikai pēc vismaz pieciem ģeneratora cikliem, kad tabulā būs ievadītas atsevišķas PostgreSQL un StarRocks vērtības. Kamēr šie rezultāti nav iegūti, datu apjoma un kontrolsummu pilnīga sakritība netiek apgalvota.

## 7. JOIN izpildes stratēģiju analīze

SQL failā ir sagatavoti trīs JOIN vaicājumi šo izpildes stratēģiju analīzei, izmantojot `EXPLAIN ANALYZE`. Konkrēto operatoru izmantošana jāapstiprina ar pilnu plānu izvadi.

**COLOCATE JOIN**

COLOCATE stratēģija tiek pārbaudīta, savienojot `payments`, `gw_transactions` un `detailed_payment_settlements` tabulas. Tā izmanto datu izvietojumu, lai samazinātu nepieciešamību pārsūtīt datus starp mezgliem.

**BROADCAST JOIN**

BROADCAST stratēģija tiek pārbaudīta, savienojot lielākās datu plūsmas ar mazākām tabulām `merchants` un `mc_visa_settlement_files`. Mazākās tabulas dati tika izplatīti vaicājuma izpildes mezgliem.

**PARTITIONED JOIN / SHUFFLE**

PARTITIONED JOIN / SHUFFLE stratēģija tiek pārbaudīta, savienojot `gw_transactions` un `mc_visa_settlement_lines` pēc `arn`. Datu pārdales operatora veids jāapstiprina ar faktiskā izpildes plāna izvadi.

### 7.1. EXPLAIN ANALYZE rezultāti

| Vaicājuma veids | Query ID | Izpildes laiks | Rezultāta rindas |
|---|---|---:|---:|
| COLOCATE JOIN | `01a23c58-6e80-7f47-a104-dc70cac8ece2` | 6.058 s | 9 |
| COLOCATE + BROADCAST JOIN | `01a23c59-79c4-7048-ad35-dc0547a18b80` | 19.718 s | 33 |
| PARTITIONED JOIN / SHUFFLE | `01a23c5b-76c8-7dfd-994f-21ab6904ad0e` | 11.956 s | 2 |

Izpildes laiki un Query ID ir iepriekš fiksētie vaicājumu rezultāti. Lai pamatotu katru stratēģiju, nepieciešams pievienot faktiskās `EXPLAIN ANALYZE` izvades operatoru rindas.

| Vaicājuma veids | Nepieciešamā plāna rinda |
|---|---|
| COLOCATE JOIN | `HASH_JOIN [COLOCATE]` — jāievieto faktiskā izvade |
| BROADCAST JOIN | `EXCHANGE [BROADCAST]` — jāievieto faktiskā izvade |
| PARTITIONED JOIN / SHUFFLE | `EXCHANGE [SHUFFLE]` vai `HASH_PARTITIONED` — jāievieto faktiskā izvade |

Norādītie izpildes laiki attiecas uz konkrētajām vaicājumu izpildes reizēm un var mainīties atkarībā no datu apjoma un sistēmas noslodzes.

## 8. Materializētais skats

Projektā izveidots materializētais skats `mv_merchant_daily_clearing`, kas paredzēts ikdienas norēķinu datu agregēšanai.

Skata grupēšanas dimensijas:

- datums (`payment_day`), kas tiek iegūts no `payments.created_at`;
- tirgotāja identifikators un nosaukums (`merchant_id`, `merchant_name`);
- valūta (`currency`);
- karšu shēma (`card_scheme`);
- izmaksas statuss (`payout_status`).

Skatā tiek aprēķināti šādi rādītāji:

- `transaction_count` — maksājumu ierakstu skaits;
- `gross_amount` — bruto summa;
- `interchange_fee` — interchange komisija;
- `scheme_fee` — karšu shēmas komisija;
- `psp_fee` — PSP komisija;
- `net_merchant_amount` — tirgotājam izmaksājamā neto summa.

StarRocks DDL failā materializētā skata atsvaidzināšana iestatīta uz 30 sekundēm. Parametra `mv_rewrite_staleness_second` vērtība ir `60`. Izpildvidē šis intervāls jāapstiprina pēc skata izveides vai atjaunošanas.

### 8.1. Materializētā skata izmantošanas pārbaude

Vaicājuma izpildes plānā tika konstatēta materializētā skata izmantošana:

```text
TABLE: mv_merchant_daily_clearing
PREAGGREGATION: ON
rollup: mv_merchant_daily_clearing
MaterializedView: true
```

Tas apliecina, ka konkrētajam pārbaudītajam vaicājumam StarRocks izmantoja materializēto skatu, nevis veica visu sākotnējo tabulu agregēšanu no jauna.

Materializētā skata definīcijā ir iekļauti abi statusa nosacījumi: `g.gw_status = 'CAPTURED'` un `p.status = 'CAPTURED'`. Vaicājuma salīdzinājumam ar skatu jāievēro šie paši filtri.

## 9. Datu konsekvences pārbaudes

Lai pārbaudītu datu savstarpējo atbilstību un norēķinu datu korektumu, tika veiktas sešas pārbaudes.

| Nr. | Pārbaude | Rezultāts |
|---:|---|---|
| 1 | `gw_transactions.raw_response` JSON satura esamība un `bin_country` lauka pieejamība | 575 269 ieraksti; 0 NULL payload un 0 trūkstošu `bin_country` lauku |
| 2 | Settlement failu un settlement rindu summu salīdzinājums | Jāapstiprina precīzas komisiju summu starpības (`diff_ic` un `diff_sf`); noapaļota sakritība nav pietiekama |
| 3 | `CAPTURED` maksājumu un detalizēto settlement ierakstu atbilstība | 0 trūkstošu vai neatbilstošu ierakstu |
| 4 | ARN un settlement failu saišu korektums | 0 bojātu saišu |
| 5 | Settlement summu matemātiskā pārbaude | 0 neatbilstošu ierakstu |
| 6 | Jauna maksājuma dzīves cikla un PostgreSQL/StarRocks sinhronizācijas pārbaude | Jāiegūst četru statusu laiki abās sistēmās un vismaz piecu ģeneratora ciklu kontrolsummas |

### 9.1. JSON datu pārbaude

Tika pārbaudīta `gw_transactions` tabulas `raw_response` lauka aizpildītība un JSON lauka `bin_country` pieejamība.

Pārbaudītajos 575 269 ierakstos netika konstatētas NULL vērtības vai trūkstošs `bin_country` lauks. Mazākais konstatētais JSON satura garums bija 2775 rakstzīmes.

### 9.2. Settlement failu un rindu salīdzinājums

Tika salīdzināts katra settlement faila ierakstu skaits un finanšu kopsummas ar attiecīgajām `mc_visa_settlement_lines` rindām.

SQL pārbaude salīdzina `diff_cnt`, `diff_gross`, `diff_ic` un `diff_sf` ar precīzu nulli. Komisiju starpību noapaļošana līdz divām zīmēm nav pieņemšanas kritērijs. Šeit jāievieto pilna vaicājuma izvade, kurā nav neviena faila ar nenulles `diff_ic` vai `diff_sf`. Ja starpības saglabājas, jālabo datu ģenerēšanas vai ielādes precizitāte, nevis jāmaina pārbaude, lai tā ignorētu starpības.

### 9.3. Maksājumu un norēķinu ierakstu atbilstība

Tika pārbaudīti `CAPTURED` statusa maksājumi, salīdzinot `payments` tabulas datus ar `detailed_payment_settlements` ierakstiem.

Netika konstatēti trūkstoši settlement ieraksti vai bruto summu neatbilstības.

### 9.4. ARN saišu pārbaude

Tika pārbaudīta saistība starp gateway transakcijām, settlement rindām un settlement failiem, izmantojot ARN un attiecīgos identifikatorus.

Pārbaudītajos `READY_FOR_PAYOUT` un `PAID_OUT` ierakstos bojātas saites netika konstatētas.

### 9.5. Settlement summu matemātiskā pārbaude

Tika pārbaudīta neto izmaksājamās summas aprēķina korektība, izmantojot formulu:

```text
net_merchant_amount =
gross_amount
- interchange_fee
- scheme_fee
- psp_fee
```

Pārbaudes rezultātā netika konstatēti ieraksti, kuros aprēķinātā neto summa atšķirtos no datubāzē saglabātās vērtības.

### 9.6. Maksājuma dzīves cikla laika pārbaude

Pārbaudei jāizmanto jauns `payment_id`, kas ģenerēts pēc testa sākuma. Katram statusam jāsaglabā PostgreSQL un StarRocks novērotais `updated_at` laiks un aizture sekundēs. Atskaitē jāievieto faktiskie rezultāti; tos nedrīkst aizstāt ar iepriekšējā maksājuma laikiem.

| Posms | Maksājuma / izmaksas statuss | PostgreSQL laiks | StarRocks laiks | Aizture, s |
|---|---|---|---|---:|
| 1 | `AUTHORIZED` | jāiegūst | jāiegūst | jāaprēķina |
| 2 | `CAPTURED` / `PENDING_CLEARING` | jāiegūst | jāiegūst | jāaprēķina |
| 3 | `READY_FOR_PAYOUT` | jāiegūst | jāiegūst | jāaprēķina |
| 4 | `PAID_OUT` | jāiegūst | jāiegūst | jāaprēķina |

### 9.7. PostgreSQL un StarRocks salīdzinājums

Šī pārbaude jāveic pēc vismaz pieciem ģeneratora cikliem. Katras no sešām tabulām ierakstu skaits un kontrolsumma jāfiksē atsevišķi PostgreSQL un StarRocks pusē, pēc tam jāsalīdzina rezultāti. Šajā atskaites versijā abu sistēmu pāru rezultāti nav pievienoti, tāpēc pārbaude vēl nav uzskatāma par pabeigtu.

## 10. Projekta SQL faili

Projektā izmantotie galvenie SQL faili:

- `sql/01_starrocks_ddl.sql` — StarRocks tabulu un materializētā skata definīcijas.
- `sql/02_flink_cdc_pipeline.sql` — Flink CDC plūsmas konfigurācija.
- `sql/03_joins_and_tests.sql` — JOIN piemēri un datu konsekvences pārbaudes.
- `02_flink_stage1.sql` — pirmā sākotnējās datu ielādes posma konfigurācija.
- `02_flink_stage2.sql` — otrā sākotnējās datu ielādes posma konfigurācija.

Runtime konfigurācijas failos, kuros izmantotas reālas datubāzu paroles, sensitīvā informācija nedrīkst tikt iekļauta versiju kontroles sistēmā. Repozitorijā jāglabā konfigurācijas ar paroles vietturiem, piemēram, `PG_PASSWORD`.

## 11. Drošība un ierobežojumi

Projektā izmantotās datubāzu paroles un citi piekļuves dati jāglabā ārpus publiskā repozitorija.

Pirms projekta publicēšanas jāpārbauda:

- `.env` un citi konfigurācijas faili;
- SQL runtime kopijas;
- datubāzu savienojumu iestatījumi;
- citi faili, kuros var būt sensitīva informācija.

Iegūtie rezultāti raksturo konkrēto izpildvidi un pārbaudes laikā izmantoto datu kopu. Kontrolsummu salīdzinājums un veiktie konsekvences testi sniedz vairākus datu korektuma pierādījumus, taču tos nevajadzētu interpretēt kā pilnu visu datu lauku salīdzinājumu vai universālu veiktspējas garantiju.

## 12. Secinājumi

Projekta ietvaros tika izveidota PostgreSQL CDC datu plūsma uz StarRocks, izmantojot Apache Flink. Sākotnējā datu ielāde tika sadalīta divos posmos, lai pielāgotos lokālās vides resursu ierobežojumiem.

Tika salīdzināts datu apjoms un kontrolsummas sešās tabulās, analizētas COLOCATE, BROADCAST un PARTITIONED JOIN izpildes stratēģijas, kā arī pārbaudīta materializētā skata izmantošana vaicājuma izpildes plānā.

Daļai datu konsekvences pārbaužu ir fiksēti rezultāti, tostarp JSON datu, maksājumu un norēķinu saišu un matemātisko summu pārbaudes. Tomēr precīza settlement komisiju summu sakritība, četru posmu dzīves cikla laiki, piecu ģeneratora ciklu PostgreSQL/StarRocks kontrolsummas un JOIN operatoru izvades šajā atskaites versijā vēl nav pilnībā dokumentētas. Tāpēc šos punktus nevar uzskatīt par pabeigtiem. Kopumā izveidotais risinājums demonstrē PostgreSQL datu izmaiņu pārraidi uz analītisko datu glabāšanas sistēmu un StarRocks iespējas darbā ar norēķinu datu analītiku.