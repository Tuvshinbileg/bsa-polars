"""
export_csv.py — DuckDB-ээс analysis_id-аар CSV рүү экспортлох.

Хэрэглээ:
    python export_csv.py <analysis_id> [table]
    python export_csv.py --all

Гаралт: exports/<analysis_id>.csv  (UTF-8, BOM-той — Excel-д нээхэд хялбар)
"""
import csv
import os
import sys
import io

import duckdb

sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")

BASE = os.path.dirname(os.path.abspath(__file__))
DB = os.path.join(BASE, "bsa.duckdb")
OUT = os.path.join(BASE, "exports")

TABLES = ["bsa_raw_statement_raw_transaction", "person_statement_raw_transaction"]

COLS = [
    "id", "analysis_id", "import_job_id", "row_index", "transaction_date",
    "credit_amount", "debit_amount", "initial_balance", "final_balance",
    "transaction_description", "counterparty_account", "branch", "created_at", "channel",
]


def export_one(con, table, analysis_id, out_dir):
    os.makedirs(out_dir, exist_ok=True)
    path = os.path.join(out_dir, f"{analysis_id}.csv")
    rows = con.execute(
        f"SELECT {', '.join(COLS)} FROM {table} WHERE analysis_id = ? "
        f"ORDER BY transaction_date, row_index",
        [analysis_id],
    ).fetchall()
    if not rows:
        return None, 0
    with open(path, "w", newline="", encoding="utf-8-sig") as f:
        w = csv.writer(f)
        w.writerow(COLS)
        w.writerows(rows)
    return path, len(rows)


def main():
    con = duckdb.connect(DB, read_only=True)

    if len(sys.argv) > 1 and sys.argv[1] == "--all":
        targets = []
        for t in TABLES:
            for (aid,) in con.execute(f"SELECT DISTINCT analysis_id FROM {t}").fetchall():
                targets.append((aid, t))
    else:
        if len(sys.argv) < 2:
            print("usage: python export_csv.py <analysis_id> [table] | --all")
            return 1
        aid = sys.argv[1]
        table = sys.argv[2] if len(sys.argv) > 2 else None
        targets = []
        for t in TABLES:
            n = con.execute(f"SELECT COUNT(*) FROM {t} WHERE analysis_id = ?", [aid]).fetchone()[0]
            if n:
                targets.append((aid, t))
        if table:
            targets = [(aid, table)]

    print(f"{'analysis_id':38} {'table':38} {'rows':>8}  file")
    print("-" * 110)
    total = 0
    for aid, table in targets:
        path, n = export_one(con, table, aid, OUT)
        if path:
            total += n
            print(f"{aid:38} {table:38} {n:>8}  {os.path.basename(path)}")
        else:
            print(f"{aid:38} {table:38} {0:>8}  (empty)")

    print("-" * 110)
    print(f"total rows exported: {total}")
    con.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())