# BSA Polars — Банкны хуулгын шинжилгээ (DuckDB → CSV → Polars)

Дансны хуулгын шинжилгээг **DuckDB**-ээс CSV рүү экспортолж, **Apache Polars** дээр бүрэн боловсруулдаг pipeline.

## Модулиуд

| Файл | Үүрэг |
|---|---|
| `export_csv.py` | `analysis_id`-аар DuckDB-ээс CSV экспортлох |
| `polars_analysis.py` | Polars LazyFrame дээр шинжилгээ (орлого, зарлага, үлдэгдэл, эрсдэл, зан төлөв) |
| `compare_backends.py` | Polars метрикийг DuckDB SQL-тэй тулгах |
| `validate_csv_vs_duckdb.py` | CSV round-trip + pandas mirror |
| `bench.py` | DuckDB vs Polars гүйцэтгэл |
| `POLARS_README.md` | Дэлгэрэнгүй баримт бичиг, SQL↔Polars, SAC-ийн тайлбар |

## Хурдан эхлэх

```bash
pip install -r requirements.txt

# 1) analysis_id-аар CSV рүү
python export_csv.py <analysis_id>

# 2) Polars-аар шинжилгээ
python polars_analysis.py exports/<analysis_id>.csv --json metrics.json

# 3) DuckDB-тэй тулгах (13 үндсэн метрик)
python compare_backends.py <analysis_id> metrics.json
```

## Өгөгдлийн аюулгүй байдал

Бодит дансны хуулга, CSV экспорт, метрик JSON, `deps/` орчин зэрэг нь `.gitignore`-д орсон тул репозиторид орохгүй. Энэ repo-д зөвхөн код, баримт бичиг байна.

## Анхаарах зүйлс

- Орлого/зарлагын чиглэлийг `detect_direction()` балансын арифметикаар тогтоодог (таамаглахгүй).
- `compare_backends.py` нь зөвхөн 13 үндсэн метрикийг тулгадаг; бүх метрикийн parity тест биш.
- Дэлгэрэнгүйг [POLARS_README.md](POLARS_README.md)-ээс үзнэ үү.
