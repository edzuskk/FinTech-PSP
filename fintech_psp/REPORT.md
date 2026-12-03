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

| Tabula | Ierakstu skaits | Kontrolsumma |
|---|---:|---:|
| `merchants` | 200 | 4.0563 |
| `payments` | 500 200 | 301330531.74 |
| `gw_transactions` | 575 269 | 650338 |
| `mc_visa_settlement_files` | 210 | 256260659.37 |
| `mc_visa_settlement_lines` | 425 147 | 256260659.37 |
| `detailed_payment_settlements` | 425 185 | 249924882.9106 |

Kontrolsummu aprēķinos izmantotās kolonnas:

| Tabula | Kontrolsummas kolonna |
|---|---|
| `merchants` | `psp_fee_percent` |
| `payments` | `amount` |
| `gw_transactions` | `attempt_no` |
| `mc_visa_settlement_files` | `total_gross_amount` |
| `mc_visa_settlement_lines` | `settlement_amount` |
| `detailed_payment_settlements` | `net_merchant_amount` |

Visās sešās tabulās PostgreSQL un StarRocks sakrita gan ierakstu skaits, gan izvēlēto kolonnu summas.

Šī pārbaude apstiprina datu atbilstību agregētā līmenī, taču tā nav pilna visu kolonnu un katras atsevišķās rindas salīdzināšana.

## 7. JOIN izpildes stratēģiju analīze

StarRocks tika analizētas trīs JOIN izpildes stratēģijas, izmantojot `EXPLAIN ANALYZE`.

**COLOCATE JOIN**

Šī stratēģija tika novērota, savienojot `payments`, `gw_transactions` un `detailed_payment_settlements` tabulas. Tā izmanto datu izvietojumu, lai samazinātu nepieciešamību pārsūtīt datus starp mezgliem.

**BROADCAST JOIN**

Šī stratēģija tika novērota, savienojot lielākās datu plūsmas ar mazākām tabulām `merchants` un `mc_visa_settlement_files`. Mazākās tabulas dati tika izplatīti vaicājuma izpildes mezgliem.

**PARTITIONED JOIN / SHUFFLE**

Šī stratēģija tika novērota, savienojot `gw_transactions` un `mc_visa_settlement_lines` pēc `arn`. Izpildes plānā tika izmantoti `EXCHANGE` operatori datu pārdalei pirms savienojuma veikšanas.

### 7.1. EXPLAIN ANALYZE rezultāti

| Vaicājuma veids | Query ID | Izpildes laiks | Rezultāta rindas |
|---|---|---:|---:|
| COLOCATE JOIN | `01a23c58-6e80-7f47-a104-dc70cac8ece2` | 6.058 s | 9 |
| COLOCATE + BROADCAST JOIN | `01a23c59-79c4-7048-ad35-dc0547a18b80` | 19.718 s | 33 |
| PARTITIONED JOIN / SHUFFLE | `01a23c5b-76c8-7dfd-994f-21ab6904ad0e` | 11.956 s | 2 |

Iegūtie izpildes plāni demonstrē, kā StarRocks izvēlas dažādas datu savienošanas stratēģijas atkarībā no tabulu izvietojuma un vaicājuma struktūras.

Norādītie izpildes laiki attiecas uz konkrētajām vaicājumu izpildes reizēm un var mainīties atkarībā no datu apjoma un sistēmas noslodzes.

## 8. Materializētais skats

Projektā izveidots materializētais skats `mv_merchant_daily_clearing`, kas paredzēts ikdienas norēķinu datu agregēšanai.

Skata grupēšanas dimensijas:

- datums (`clearing_day`);
- tirgotāja identifikators un nosaukums (`merchant_id`, `merchant_name`);
- valūta (`currency`);
- karšu shēma (`card_scheme`);
- izmaksas statuss (`payout_status`).

Skatā tiek aprēķināti šādi rādītāji:

- `settlement_count` — norēķinu ierakstu skaits;
- `gross_amount` — bruto summa;
- `interchange_fee` — interchange komisija;
- `scheme_fee` — karšu shēmas komisija;
- `psp_fee` — PSP komisija;
- `net_merchant_amount` — tirgotājam izmaksājamā neto summa.

Materializētā skata atsvaidzināšana konfigurēta ik pēc 60 sekundēm. Parametra `mv_rewrite_staleness_second` vērtība ir `60`.

### 8.1. Materializētā skata izmantošanas pārbaude

Vaicājuma izpildes plānā tika konstatēta materializētā skata izmantošana:

```text
TABLE: mv_merchant_daily_clearing
PREAGGREGATION: ON
rollup: mv_merchant_daily_clearing
MaterializedView: true
```

Tas apliecina, ka konkrētajam pārbaudītajam vaicājumam StarRocks izmantoja materializēto skatu, nevis veica visu sākotnējo tabulu agregēšanu no jauna.

Jāņem vērā, ka veiksmīgajā pārbaudē izmantotais vaicājums nesaturēja papildu `CAPTURED` statusa filtrus, jo šie filtri nav iekļauti materializētā skata definīcijā.

## 9. Datu konsekvences pārbaudes

Lai pārbaudītu datu savstarpējo atbilstību un norēķinu datu korektumu, tika veiktas sešas pārbaudes.

| Nr. | Pārbaude | Rezultāts |
|---:|---|---|
| 1 | `gw_transactions.raw_response` JSON satura esamība un `bin_country` lauka pieejamība | 575 269 ieraksti; 0 NULL payload un 0 trūkstošu `bin_country` lauku |
| 2 | Settlement failu un settlement rindu summu salīdzinājums | 0 ierakstu skaita un bruto summas neatbilstību; komisiju summas sakrīt pēc noapaļošanas līdz 2 zīmēm |
| 3 | `CAPTURED` maksājumu un detalizēto settlement ierakstu atbilstība | 0 trūkstošu vai neatbilstošu ierakstu |
| 4 | ARN un settlement failu saišu korektums | 0 bojātu saišu |
| 5 | Settlement summu matemātiskā pārbaude | 0 neatbilstošu ierakstu |
| 6 | PostgreSQL un StarRocks datu salīdzinājums | 0 neatbilstību ierakstu skaitā un izvēlēto kolonnu summās visās sešās tabulās |

### 9.1. JSON datu pārbaude

Tika pārbaudīta `gw_transactions` tabulas `raw_response` lauka aizpildītība un JSON lauka `bin_country` pieejamība.

Pārbaudītajos 575 269 ierakstos netika konstatētas NULL vērtības vai trūkstošs `bin_country` lauks. Mazākais konstatētais JSON satura garums bija 2775 rakstzīmes.

### 9.2. Settlement failu un rindu salīdzinājums

Tika salīdzināts katra settlement faila ierakstu skaits un finanšu kopsummas ar attiecīgajām `mc_visa_settlement_lines` rindām.

Ierakstu skaita un bruto summas neatbilstības netika konstatētas. Interchange un scheme komisiju summas sakrita pēc noapaļošanas līdz divām zīmēm aiz komata.

Nelielās sākotnējās starpības radās atšķirīgas decimālās precizitātes dēļ: failu kopsummas tika salīdzinātas ar precīzākām rindu līmeņa vērtībām.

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

### 9.6. PostgreSQL un StarRocks salīdzinājums

Noslēdzošajā datu konsekvences pārbaudē tika salīdzināts ierakstu skaits un izvēlēto skaitlisko kolonnu summas abās datubāzēs.

Visās sešās tabulās iegūtie rezultāti sakrita. Šī pārbaude papildina iepriekšējās mērķētās pārbaudes, taču neaizstāj pilnu visu kolonnu salīdzināšanu pa rindām.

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

Veiktās sešas datu konsekvences pārbaudes neuzrādīja neatbilstības atbilstoši katras pārbaudes definētajiem nosacījumiem. Kopumā izveidotais risinājums demonstrē PostgreSQL datu izmaiņu pārraidi uz analītisko datu glabāšanas sistēmu un StarRocks iespējas darbā ar norēķinu datu analītiku.