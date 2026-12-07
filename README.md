
# FinTech PSP — tehniskā atskaite

## 1. Projekta mērķis

Projekta mērķis ir izveidot FinTech maksājumu datu konveijeru, izmantojot PostgreSQL, Apache Flink, Flink CDC un StarRocks.

Tika izstrādāta sešu savstarpēji saistītu tabulu datu plūsma, veikti JOIN veiktspējas eksperimenti, izveidots materializētais skats un sagatavotas datu kvalitātes pārbaudes.

## 2. Izmantotās tehnoloģijas

| Komponents | Versija |
|---|---|
| PostgreSQL | benchmark_db |
| Apache Flink | 1.20.3 |
| Flink CDC | 3.5.0 |
| StarRocks | 4.1.7 |
| StarRocks Connector | 1.2.16 |

## 3. PostgreSQL datu apjoms

Saglabātajā datu momentuzņēmumā iegūti šādi rezultāti:

| Tabula | Rindu skaits | Kontrolsumma |
|---|---:|---:|
| merchants | 200 | 4.0563 |
| payments | 500 567 | 301501557.2400 |
| gw_transactions | 575 680 | 650793.0000 |
| mc_visa_settlement_files | 407 | 256409765.4900 |
| mc_visa_settlement_lines | 425 461 | 256409765.4900 |
| detailed_payment_settlements | 425 496 | 250067702.7243 |

Šie skaitļi raksturo konkrētu PostgreSQL validācijas momentuzņēmumu.

## 4. JOIN veiktspējas eksperimenti

Tika salīdzinātas trīs StarRocks JOIN stratēģijas.

| JOIN stratēģija | Kopējais laiks | Izpildes laiks | Tīkla laiks |
|---|---:|---:|---:|
| COLOCATE | 2.592 s | 1.969 s | 1.272 ms |
| BROADCAST | 15.889 s | 11.312 s | 30.182 ms |
| SHUFFLE | 7.405 s | 5.015 s | 833.181 ms |

Šie rezultāti raksturo konkrētos eksperimentus un to izpildes vidi. Tā kā vaicājumi veic atšķirīgu darbu, tie nav uzskatāmi par pilnīgi izolētu viena vaicājuma salīdzinājumu.

## 5. Materializētais skats

Izveidots asinhronais materializētais skats:

mv_merchant_daily_clearing

Konfigurācija:
- Atsvaidzināšanas intervāls: 1 minūte.
- mv_rewrite_staleness_second: 60.
- Agregācija pēc tirgotāja un norēķinu dimensijām.

Saglabātajā EXPLAIN plānā redzami:
- TABLE: mv_merchant_daily_clearing
- rollup: mv_merchant_daily_clearing
- MaterializedView: true

Tas apstiprina Transparent Query Rewrite izmantošanu konkrētajā izpildē.

## 6. CDC un datu konsistence

Tika sagatavots PostgreSQL CDC → Flink → StarRocks konveijers.

Konfigurācijā izmantots:
- Checkpoint intervāls: 30 sekundes.
- EXACTLY_ONCE checkpoint režīms.
- Paralēlisms: 1.

Tomēr saglabātajos izpildes pierādījumos ir StarRocks backend/replica pieejamības kļūdas un CDC darba pārtraukums. Tādēļ pilna datu paritāte un ilgstoša nepārtraukta CDC darbība nav apstiprināta.

## 7. Secinājumi

Eksperimentos tika demonstrētas vairākas StarRocks JOIN stratēģijas un materializētā skata izmantošana Transparent Query Rewrite vajadzībām.

PostgreSQL datu ģenerēšana un validācija tika veikta, un tika iegūti konkrēti datu apjoma un veiktspējas mērījumi.

CDC stabilitātei un pilnai PostgreSQL/StarRocks datu paritātei nepieciešama atkārtota pārbaude pēc StarRocks vides atjaunošanas.
