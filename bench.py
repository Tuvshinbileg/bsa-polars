"""
bench.py — DuckDB vs Polars гүйцэтгэлийн харьцуулалт (ижил ажиллагаа).

Хэрэглээ:
    python bench.py exports/<analysis_id>.csv [analysis_id]
"""
import io
import os
import statistics
import sys
import time

import duckdb
import polars as pl

sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")

BASE = os.path.dirname(os.path.abspath(__file__))
DB = os.path.join(BASE, "bsa.duckdb")
N = 5


def bench(fn, n=N):
    ts = []
    for _ in range(n):
        t0 = time.perf_counter()
        fn()
        ts.append((time.perf_counter() - t0) * 1000)
    return statistics.median(ts)


def main():
    csv = sys.argv[1]
    aid = sys.argv[2] if len(sys.argv) > 2 else None

    # ---- Polars
    def polars_job():
        lf = pl.scan_csv(csv, try_parse_dates=True, encoding="utf8-lossy")
        return (
            lf.filter(pl.col("debit_amount") > 0)
            .with_columns(month=pl.col("transaction_date").dt.strftime("%Y-%m"))
            .group_by("month")
            .agg(n=pl.len(), amount=pl.col("debit_amount").sum())
            .sort("month")
            .collect()
        )

    polars_job()  # warm-up
    t_polars = bench(polars_job)

    # ---- DuckDB (ижил CSV дээр)
    def duck_job():
        con = duckdb.connect()
        try:
            return con.execute(
                f"""SELECT strftime(transaction_date,'%Y-%m') m, COUNT(*) n, SUM(debit_amount) amt
                    FROM read_csv_auto('{csv.replace(chr(92), "/")}')
                    WHERE debit_amount > 0 GROUP BY 1 ORDER BY 1"""
            ).fetchall()
        finally:
            con.close()

    duck_job()
    t_duck = bench(duck_job)

    print("=" * 62)
    print(f"  {os.path.basename(csv)}  (median of {N} runs)")
    print("=" * 62)
    print(f"  Polars  : {t_polars:8.1f} ms")
    print(f"  DuckDB  : {t_duck:8.1f} ms")
    print(f"  Харьцаа : Polars/DuckDB = {t_polars / t_duck:.2f}x")
    print()
    print("  Ажиллагаа: CSV унших + сараар бүлэглэх + нийлбэр (нэг удаагийн, cold start)")


if __name__ == "__main__":
    main()