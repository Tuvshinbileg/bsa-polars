# DuckDB → CSV → Apache Polars шинжилгээ

Дансны хуулгын шинжилгээг SQL-ээс салгаж, **DataFrame (Polars)** дээр хийх pipeline.

```
bsa.duckdb ──(1) export_csv.py──▶ exports/<analysis_id>.csv ──(2) polars_analysis.py──▶ metrics.json + тайлан
                                                                     │
                                                     (3) compare_backends.py ──▶ DuckDB-тэй тулгах
```

> ⚠️ **Өгөгдлийн аюулгүй байдал:** бодит дансны хуулга (`*.duckdb`), CSV экспорт (`exports/`), метрик JSON (`metrics_*.json`) нь git-д орохгүй (`.gitignore`). Репозиторид зөвхөн код, баримт бичиг байна.

---

## 1. Файлууд

| Файл | Үүрэг |
|---|---|
| `export_csv.py` | `analysis_id`-аар DuckDB-ээс CSV экспортлох |
| `polars_analysis.py` | CSV-г Polars LazyFrame-ээр уншиж бүрэн шинжилгээ хийх |
| `compare_backends.py` | Polars метрикийг DuckDB SQL-тэй тулгах |
| `validate_csv_vs_duckdb.py` | CSV round-trip + pandas mirror-ээр шалгах |
| `bench.py` | DuckDB vs Polars гүйцэтгэл |

---

## 2. Хэрэглэх заавар

```bash
pip install -r requirements.txt

# 1) CSV рүү
python export_csv.py <analysis_id>
python export_csv.py --all

# 2) Polars-аар шинжилгээ
python polars_analysis.py exports/<analysis_id>.csv --json metrics.json

# 3) DuckDB-тэй тулгах
python compare_backends.py <analysis_id> metrics.json

# 4) Гүйцэтгэл
python bench.py exports/<analysis_id>.csv
```

CSV экспорт нь `transaction_date, row_index`-ээр эрэмбэлж бичдэг тул `polars_analysis.py`-ийн `.first()/.last()` үлдэгдэл нь зөв эхний/эцсийн утгыг авна.

---

## 3. Суулгац

Polars 2.x нь ихэвчлэн **хоёр багц** байдаг:

- `polars` — Python код
- `polars-runtime-64` — native Rust binary (`_polars_runtime.pyd`)

Хэрэв `import polars` хийхэд `Polars binary is missing` эсвэл `DLL load failed` гарвал:

```bash
pip install polars-runtime-64
```

### ⚠️ Windows Smart App Control

Зарим Windows 11 орчинд Smart App Control (SAC) нь гарын үсэггүй `.pyd` файлыг блоклож, дараах алдаа өгдөг:

```
ImportError: DLL load failed while importing _polars_runtime:
             An Application Control policy has blocked this file.
```

Шалгах:

```powershell
(Get-ItemProperty "HKLM:\SYSTEM\CurrentControlSet\Control\CI\Policy").VerifiedAndReputablePolicyState
```

- `1` = SAC асаалттай → Polars-ийн binary блоклогдож болно.
- `0` = SAC унтраалттай.

Сонголтууд: WSL2/Linux дээр ажиллуулах, эсвэл SAC-г унтраах. **SAC-г унтраах нь буцаах боломжгүй** (Windows дахин суулгахгүйгээр дахин асаахгүй) тул зөвхөн машины эзэн шийднэ.

---

## 4. DuckDB SQL ↔ Polars илэрхийлэл

| DuckDB SQL | Polars |
|---|---|
| `WHERE analysis_id = ?` | `pl.scan_csv(path)` — файл аль хэдийн шүүгдсэн |
| `SUM(x)` / `COUNT(*)` / `MEDIAN(x)` | `pl.col("x").sum()` / `pl.len()` / `pl.col("x").median()` |
| `GROUP BY strftime(d,'%Y-%m')` | `.with_columns(month=pl.col("d").dt.strftime("%Y-%m")).group_by("month")` |
| `EXTRACT(DAY FROM d)` | `pl.col("d").dt.day()` |
| `EXTRACT(DOW FROM d)` | `pl.col("d").dt.weekday()` |
| `DATE_TRUNC('day', d)` | `pl.col("d").dt.date()` |
| `LAG(x) OVER (ORDER BY d)` | `pl.col("x").shift(1).over("d")` |
| `COUNT(DISTINCT x)` | `pl.col("x").drop_nulls().n_unique()` |
| `regexp_matches(x, pat)` | `pl.col("x").str.contains(pat)` |
| `HAVING SUM(a)>0 AND SUM(b)>0` | agg-ийн дараа `.filter((pl.col("a")>0) & (pl.col("b")>0))` |
| `ORDER BY x DESC LIMIT 15` | `.sort("x", descending=True).head(15)` |
| Lazy | `pl.scan_csv(...)` → `.collect()` |

---

## 5. Баталгаажуулалт — Polars ≡ DuckDB

`compare_backends.py` нь **13 үндсэн метрик**-ийг Polars JSON ба DuckDB SQL-ийн үр дүнтэй тулгадаг:

`rows`, `inflow_total`, `inflow_n`, `inflow_median`, `inflow_sources`, `outflow_total`, `outflow_n`, `balance_min`, `balance_max`, `balance_avg`, `net_cashflow`, `zero_days`, `round_trip`.

Туршилтын хоёр бодит хуулга дээр эдгээр 13 метрик бүгд яг таарсан. Бодит `analysis_id`, дүн, гүйлгээний мэдээллийг нууцлалын үүднээс repo-д оруулаагүй.

> Анхаар: энэ нь бүх Polars метрикийн бүрэн parity тест биш. Зөвхөн дээрх 13 метрик баталгаажсан. Бусад метрикийн тодорхойлолтыг `polars_analysis.py` болон `POLARS_README`-ийн 7-р хэсгээс үзнэ үү.

---

## 6. Гүйцэтгэл

Хэдэн мянган мөртэй CSV дээр (median of 5):

| Үйлдэл | Polars | DuckDB |
|---|---|---|
| CSV унших + сараар бүлэглэх + нийлбэр | ~8 ms | ~55 ms |

Энэ нь жижиг өгөгдөл дээрх micro-benchmark бөгөөд DuckDB-ийн `read_csv_auto` нь дуудагдах бүрт бүрэн schema sniffing хийдэг. Том өгөгдөл, JOIN, CTE дээр дүр зураг өөр байж болно.

---

## 7. Анхаарах зүйлс

1. **Чиглэл:** `credit_amount` = орлого гэж ХЭЗЭЭ Ч таамаглахгүй. `detect_direction()` нь `final - initial` арифметикаар батална. Зарим банкны хуулгад `debit_amount` = орлого, `credit_amount` = зарлага байж болно.
2. **Төрөл таамаглал:** Polars `scan_csv` нь дансны дугаар мэт текст баганыг бүхэл тоо гэж таамаглаж болно. `load()` нь текстийг `Utf8`, тоон баганыг `Float64` болгож хүчээр хөрвүүлдэг.
3. **`n_unique()` нь null-ыг тоолдог** — `COUNT(DISTINCT)`-тэй тэнцүүлэх бол `.drop_nulls()` заавал.
4. **Бүрэн бус сар:** эхний/сүүлийн сар хуанлийн хувьд бүтэн биш бол дундаж/хэлбэлзлийг гуйвуулна. `_partial_months()` үүнийг илрүүлж, `monthly_avg_full` (зөвхөн бүрэн сараар) тооцно.
5. **CSV кодчилол:** `utf-8-sig` (BOM); Polars `encoding="utf8-lossy"`-ээр уншина.
6. **Олон хүснэгт:** нэг `analysis_id` хоёр хүснэгтэд (`bsa_raw_...`, `person_...`) давхар байж болно. `export_csv.py` нь ижил файлын нэрээр бичдэг тул аль хүснэгтээс экспортолсныг шалгах хэрэгтэй.
7. **`recurring_total` = "давтагдах зарлага"**, яг "тогтмол зарлага" биш: ижил тайлбар 3+ сард гарсан нийлбэр. Жишээ нь нийлүүлэгчийн олон өөр дүнтэй төлбөр орж болно. Хэрэв тогтмол зардал гэж ашиглах бол ижил дүн/үечилсэн огноогоор нэмж шалгах хэрэгтэй.
8. **`last_month_surge_ratio`** нь "сүүлийн бүрэн сар vs өмнөх бүрэн саруудын дундаж"; DuckDB-ийн анхны шинжилгээнд "max сар / дундаж" ашигласантай ижил биш.
9. **Дутуу шалгалт:** балансын тасралт (`initial_balance == өмнөх final_balance`) шалгалт `polars_analysis.py`-д одоогоор байхгүй; `validate_csv_vs_duckdb.py` нь үндсэн метрикийг л шалгадаг.
