"""
validate_csv_vs_duckdb.py — CSV экспорт алдаагүй эсэх, метрикийн логик зөв эсэхийг шалгана.

Гурван эх сурвалжийг тулгана:
    1) DuckDB (шууд SQL)
    2) CSV → pandas (Polars-ийн логикийн ижил хувилбар)
    3) CSV → мөрийн тоо/нийлбэр (round-trip бүрэн бүтэн байдал)

Хэрэглээ:
    python validate_csv_vs_duckdb.py <analysis_id> [table]
"""
import io
import os
import sys

import duckdb
import pandas as pd

sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")

BASE = os.path.dirname(os.path.abspath(__file__))
DB = os.path.join(BASE, "bsa.duckdb")
TABLES = ["bsa_raw_statement_raw_transaction", "person_statement_raw_transaction"]
LOAN_PAT = r"(?i)(?:zeel|зээл|төлөлт|tololt|tolov|зээлийн)"


def duckdb_metrics(con, table, aid):
    q = lambda sql, p=None: con.execute(sql, p).fetchone()
    m = {}
    m["rows"] = q(f"SELECT COUNT(*) FROM {table} WHERE analysis_id=?", [aid])[0]

    d = q(
        f"""SELECT
              sum(CASE WHEN final_balance-initial_balance =  credit_amount THEN 1 ELSE 0 END),
              sum(CASE WHEN final_balance-initial_balance = -credit_amount THEN 1 ELSE 0 END),
              sum(CASE WHEN final_balance-initial_balance =  debit_amount  THEN 1 ELSE 0 END),
              sum(CASE WHEN final_balance-initial_balance = -debit_amount  THEN 1 ELSE 0 END)
            FROM {table} WHERE analysis_id=?""",
        [aid],
    )
    m["cr_pos"], m["cr_neg"], m["dr_pos"], m["dr_neg"] = d
    inflow = "debit_amount" if d[1] >= d[0] else "credit_amount"
    outflow = "credit_amount" if inflow == "debit_amount" else "debit_amount"
    m["inflow"], m["outflow"] = inflow, outflow

    r = q(
        f"""SELECT sum({inflow}), count(*), median({inflow}),
                   count(DISTINCT counterparty_account),
                   sum({outflow}), count(*)
            FROM {table} WHERE analysis_id=? AND {inflow}>0""",
        [aid],
    )
    m["in_total"], m["in_n"], m["in_median"], m["in_distinct_cp"] = r[0], r[1], r[2], r[3]

    r2 = q(f"SELECT sum({outflow}), count(*) FROM {table} WHERE analysis_id=? AND {outflow}>0", [aid])
    m["out_total"], m["out_n"] = r2

    r3 = q(
        f"""SELECT min(final_balance), max(final_balance), avg(final_balance),
                   first(initial_balance ORDER BY transaction_date, row_index),
                   last(final_balance ORDER BY transaction_date, row_index)
            FROM {table} WHERE analysis_id=?""",
        [aid],
    )
    m["bal_min"], m["bal_max"], m["bal_avg"], m["bal_first"], m["bal_last"] = r3
    m["net_cashflow"] = m["in_total"] - m["out_total"]

    m["monthly_in"] = con.execute(
        f"""SELECT strftime(transaction_date,'%Y-%m') m, sum({inflow})
            FROM {table} WHERE analysis_id=? AND {inflow}>0 GROUP BY 1 ORDER BY 1""",
        [aid],
    ).fetchall()

    m["zero_days"] = q(
        f"""SELECT COUNT(*) FROM (
              SELECT date_trunc('day',transaction_date) d, min(final_balance) mb
              FROM {table} WHERE analysis_id=? GROUP BY 1) WHERE mb<=0""",
        [aid],
    )[0]

    m["round_trip"] = q(
        f"""SELECT COUNT(*) FROM (
              SELECT counterparty_account FROM {table}
              WHERE analysis_id=? AND counterparty_account IS NOT NULL AND counterparty_account<>''
              GROUP BY 1
              HAVING sum({inflow})>0 AND sum({outflow})>0)""",
        [aid],
    )[0]

    m["loan_total"] = q(
        f"""SELECT COALESCE(sum({outflow}),0) FROM {table}
            WHERE analysis_id=? AND {outflow}>0
              AND regexp_matches(transaction_description, '(?i)(zeel|зээл|төлөлт|tololt|tolov|зээлийн)')""",
        [aid],
    )[0]
    return m


def pandas_metrics(csv_path):
    """Polars кодын шууд орчуулга — ижил логик."""
    df = pd.read_csv(csv_path, encoding="utf-8-sig", parse_dates=["transaction_date", "created_at"])
    for c in ("credit_amount", "debit_amount", "initial_balance", "final_balance"):
        df[c] = pd.to_numeric(df[c], errors="coerce").astype("float64")

    m = {"rows": len(df)}

    delta = df["final_balance"] - df["initial_balance"]
    m["cr_pos"] = int((delta == df["credit_amount"]).sum())
    m["cr_neg"] = int((delta == -df["credit_amount"]).sum())
    m["dr_pos"] = int((delta == df["debit_amount"]).sum())
    m["dr_neg"] = int((delta == -df["debit_amount"]).sum())

    inflow = "debit_amount" if m["cr_neg"] >= m["cr_pos"] else "credit_amount"
    outflow = "credit_amount" if inflow == "debit_amount" else "debit_amount"
    m["inflow"], m["outflow"] = inflow, outflow

    inc = df[df[inflow] > 0]
    out = df[df[outflow] > 0]
    m["in_total"] = float(inc[inflow].sum())
    m["in_n"] = int(len(inc))
    m["in_median"] = float(inc[inflow].median())
    m["in_distinct_cp"] = int(inc["counterparty_account"].nunique(dropna=True))
    m["out_total"] = float(out[outflow].sum())
    m["out_n"] = int(len(out))

    m["bal_min"] = float(df["final_balance"].min())
    m["bal_max"] = float(df["final_balance"].max())
    m["bal_avg"] = float(df["final_balance"].mean())
    m["bal_first"] = float(df["initial_balance"].iloc[0])
    m["bal_last"] = float(df["final_balance"].iloc[-1])
    m["net_cashflow"] = m["in_total"] - m["out_total"]

    g = inc.assign(m=inc["transaction_date"].dt.strftime("%Y-%m")).groupby("m")[inflow].sum()
    m["monthly_in"] = [(k, float(v)) for k, v in g.items()]

    daily = df.assign(d=df["transaction_date"].dt.date).groupby("d")["final_balance"].min()
    m["zero_days"] = int((daily <= 0).sum())

    cp = df[df["counterparty_account"].notna() & (df["counterparty_account"] != "")]
    agg = cp.groupby("counterparty_account").agg(i=(inflow, "sum"), o=(outflow, "sum"))
    m["round_trip"] = int(((agg["i"] > 0) & (agg["o"] > 0)).sum())

    loan = out[out["transaction_description"].fillna("").str.contains(LOAN_PAT, regex=True)]
    m["loan_total"] = float(loan[outflow].sum())
    return m


def main():
    if len(sys.argv) < 2:
        print(__doc__)
        return 1
    aid = sys.argv[1]
    table = sys.argv[2] if len(sys.argv) > 2 else None

    con = duckdb.connect(DB, read_only=True)
    if table is None:
        for t in TABLES:
            n = con.execute(f"SELECT COUNT(*) FROM {t} WHERE analysis_id=?", [aid]).fetchone()[0]
            if n:
                table = t
                break
    if table is None:
        print(f"{aid}: олдсонгүй")
        return 1

    csv_path = os.path.join(BASE, "exports", f"{aid}.csv")
    if not os.path.exists(csv_path):
        print(f"CSV байхгүй: {csv_path}\nЭхлээд: python export_csv.py {aid}")
        return 1

    d = duckdb_metrics(con, table, aid)
    p = pandas_metrics(csv_path)

    keys = [
        "rows", "cr_pos", "cr_neg", "dr_pos", "dr_neg", "inflow", "outflow",
        "in_total", "in_n", "in_median", "in_distinct_cp", "out_total", "out_n",
        "bal_min", "bal_max", "bal_avg", "bal_first", "bal_last",
        "net_cashflow", "zero_days", "round_trip", "loan_total",
    ]

    print("=" * 84)
    print(f"  analysis_id: {aid}")
    print(f"  table:       {table}")
    print(f"  csv:         {os.path.basename(csv_path)}")
    print("=" * 84)
    print(f"{'метрик':22} {'DuckDB':>26} {'CSV→pandas':>26}  {'':>4}")
    print("-" * 84)

    mismatches = 0
    for k in keys:
        a, b = d[k], p[k]
        if isinstance(a, float) or isinstance(b, float):
            same = a is not None and b is not None and abs(float(a) - float(b)) < 0.01
        else:
            same = a == b
        if not same:
            mismatches += 1
        flag = "OK" if same else "MISMATCH"
        fa = f"{a:,.2f}" if isinstance(a, float) else f"{a:,}" if isinstance(a, int) else str(a)
        fb = f"{b:,.2f}" if isinstance(b, float) else f"{b:,}" if isinstance(b, int) else str(b)
        print(f"{k:22} {fa:>26} {fb:>26}  {flag}")

    # сарын цуваа
    print("\n-- сарын орлого --")
    dm = {m: v for m, v in d["monthly_in"]}
    pm = dict(p["monthly_in"])
    for k in sorted(set(dm) | set(pm)):
        a, b = dm.get(k, 0), pm.get(k, 0)
        same = abs(a - b) < 0.01
        if not same:
            mismatches += 1
        print(f"  {k}  DuckDB={a:>16,.2f}   pandas={b:>16,.2f}   {'OK' if same else 'MISMATCH'}")

    print("\n" + "=" * 84)
    print(f"  Дүн: {'БҮХ МЕТРИК ТААРЧ БАЙНА ✅' if mismatches == 0 else f'{mismatches} зөрүү ❌'}")
    print("=" * 84)
    con.close()
    return 0 if mismatches == 0 else 2


if __name__ == "__main__":
    raise SystemExit(main())