"""
compare_backends.py — Polars метрикийг DuckDB SQL-тэй тулгана.

Хэрэглээ:
    python compare_backends.py <analysis_id> <metrics.json> [table]
"""
import io
import json
import os
import sys

import duckdb

sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")

BASE = os.path.dirname(os.path.abspath(__file__))
DB = os.path.join(BASE, "bsa.duckdb")
TABLES = ["bsa_raw_statement_raw_transaction", "person_statement_raw_transaction"]


def main():
    aid, json_path = sys.argv[1], sys.argv[2]
    table = sys.argv[3] if len(sys.argv) > 3 else None

    con = duckdb.connect(DB, read_only=True)
    if table is None:
        for t in TABLES:
            n = con.execute(f"SELECT COUNT(*) FROM {t} WHERE analysis_id=?", [aid]).fetchone()[0]
            if n:
                table = t
                break

    m = json.load(open(json_path, encoding="utf-8"))
    inflow, outflow = m["meta"]["inflow_col"], m["meta"]["outflow_col"]

    def q(sql, p=None):
        return con.execute(sql, p).fetchone()

    checks = []
    checks.append(("rows", m["meta"]["rows"],
                   q(f"SELECT COUNT(*) FROM {table} WHERE analysis_id=?", [aid])[0]))
    checks.append(("inflow_total", m["income"]["total"],
                   q(f"SELECT sum({inflow}) FROM {table} WHERE analysis_id=? AND {inflow}>0", [aid])[0]))
    checks.append(("inflow_n", m["income"]["n"],
                   q(f"SELECT COUNT(*) FROM {table} WHERE analysis_id=? AND {inflow}>0", [aid])[0]))
    checks.append(("inflow_median", m["income"]["median"],
                   q(f"SELECT median({inflow}) FROM {table} WHERE analysis_id=? AND {inflow}>0", [aid])[0]))
    checks.append(("inflow_sources", m["income"]["distinct_cp"],
                   q(f"SELECT COUNT(DISTINCT counterparty_account) FROM {table} WHERE analysis_id=? AND {inflow}>0", [aid])[0]))
    checks.append(("outflow_total", m["expense"]["total"],
                   q(f"SELECT sum({outflow}) FROM {table} WHERE analysis_id=? AND {outflow}>0", [aid])[0]))
    checks.append(("outflow_n", m["expense"]["n"],
                   q(f"SELECT COUNT(*) FROM {table} WHERE analysis_id=? AND {outflow}>0", [aid])[0]))
    checks.append(("balance_min", m["balance"]["min_balance"],
                   q(f"SELECT min(final_balance) FROM {table} WHERE analysis_id=?", [aid])[0]))
    checks.append(("balance_max", m["balance"]["max_balance"],
                   q(f"SELECT max(final_balance) FROM {table} WHERE analysis_id=?", [aid])[0]))
    checks.append(("balance_avg", m["balance"]["avg_balance"],
                   q(f"SELECT avg(final_balance) FROM {table} WHERE analysis_id=?", [aid])[0]))
    checks.append(("net_cashflow", m["balance"]["net_cashflow"],
                   q(f"SELECT sum({inflow})-sum({outflow}) FROM {table} WHERE analysis_id=?", [aid])[0]))
    checks.append(("zero_days", m["balance"]["zero_balance_days"],
                   q(f"""SELECT COUNT(*) FROM (
                          SELECT date_trunc('day',transaction_date) d, min(final_balance) mb
                          FROM {table} WHERE analysis_id=? GROUP BY 1) WHERE mb<=0""", [aid])[0]))
    checks.append(("round_trip", m["risk"]["round_trip_count"],
                   q(f"""SELECT COUNT(*) FROM (
                          SELECT counterparty_account FROM {table}
                          WHERE analysis_id=? AND counterparty_account IS NOT NULL AND counterparty_account<>''
                          GROUP BY 1 HAVING sum({inflow})>0 AND sum({outflow})>0)""", [aid])[0]))

    print("=" * 78)
    print(f"  {os.path.basename(json_path)}  vs  DuckDB ({table})")
    print("=" * 78)
    print(f"{'метрик':20} {'Polars':>22} {'DuckDB':>22}  ")
    print("-" * 78)
    bad = 0
    for name, a, b in checks:
        same = (abs(float(a) - float(b)) < 0.01) if isinstance(a, (int, float)) else a == b
        if not same:
            bad += 1
        fa = f"{a:,.2f}" if isinstance(a, float) else f"{a:,}"
        fb = f"{b:,.2f}" if isinstance(b, float) else f"{b:,}"
        print(f"{name:20} {fa:>22} {fb:>22}  {'OK' if same else 'MISMATCH'}")
    print("-" * 78)
    print(f"  {'БҮГД ТААРЧ БАЙНА ✅' if bad == 0 else f'{bad} зөрүү ❌'}")
    con.close()
    return 0 if bad == 0 else 2


if __name__ == "__main__":
    raise SystemExit(main())