"""
polars_analysis.py — Дансны хуулгын шинжилгээ Apache Polars-оор.

Урсгал:
    DuckDB --(export_csv.py)--> exports/<analysis_id>.csv --(энэ скрипт)--> metrics JSON + тайлан

Хэрэглээ:
    python polars_analysis.py exports/<analysis_id>.csv [--json out.json]

Анхаар:
    * Чиглэлийг (credit/debit аль нь орлого вэ) ХЭЗЭЭ Ч таамаглахгүй — балансын
      арифметикаар (final = initial + inflow - outflow) баталж тогтооно.
    * Бүх тооцоо LazyFrame дээр — Polars query optimizer-т үлдээнэ.
"""
from __future__ import annotations

import io
import json
import sys
from pathlib import Path

import polars as pl

sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")

# ---------------------------------------------------------------- IO

DATE_COLS = ("transaction_date", "created_at")
NUM_COLS = ("credit_amount", "debit_amount", "initial_balance", "final_balance")
TEXT_COLS = (
    "analysis_id", "import_job_id", "transaction_description",
    "counterparty_account", "branch", "channel",
)


def load(path: str | Path) -> pl.LazyFrame:
    """CSV-г lazy-аар уншина (UTF-8 BOM-той ч ажиллана)."""
    lf = pl.scan_csv(
        path,
        try_parse_dates=True,
        infer_schema_length=10_000,
        null_values=["", "NULL", "None"],
        encoding="utf8-lossy",
    )
    schema = lf.collect_schema()
    # CSV-ээс ирсэн тоон баганыг заавал Float64 болгоно (null/empty-тэй тулгардаг)
    casts = [pl.col(c).cast(pl.Float64, strict=False) for c in NUM_COLS if c in schema]
    # Текстийг заавал Utf8 болгоно — эс бөгөөс "500000" гэх мэт утгыг тоо гэж таамаглана
    casts += [pl.col(c).cast(pl.Utf8, strict=False) for c in TEXT_COLS if c in schema]
    return lf.with_columns(casts)


# ---------------------------------------------------------------- чиглэл

def detect_direction(lf: pl.LazyFrame) -> dict:
    """Балансын арифметикаар аль багана орлого, аль нь зарлага болохыг тогтооно."""
    row = lf.select(
        cr_pos=((pl.col("final_balance") - pl.col("initial_balance")) == pl.col("credit_amount")).sum(),
        cr_neg=((pl.col("final_balance") - pl.col("initial_balance")) == -pl.col("credit_amount")).sum(),
        dr_pos=((pl.col("final_balance") - pl.col("initial_balance")) == pl.col("debit_amount")).sum(),
        dr_neg=((pl.col("final_balance") - pl.col("initial_balance")) == -pl.col("debit_amount")).sum(),
        n=pl.len(),
    ).collect().row(0, named=True)

    # credit багана балансыг бууруулж (cr_neg) байвал credit = зарлага
    if row["cr_neg"] >= row["cr_pos"]:
        inflow, outflow = "debit_amount", "credit_amount"
    else:
        inflow, outflow = "credit_amount", "debit_amount"

    row.update(inflow=inflow, outflow=outflow, n_rows=row.pop("n"))
    return row


# ---------------------------------------------------------------- орлого

def _partial_months(min_dt, max_dt) -> set[str]:
    """Хуанлийн хувьд бүтэн бус саруудыг (эхний/сүүлийн тасархай) буцаана."""
    import calendar

    out: set[str] = set()
    if min_dt.day > 1:
        out.add(min_dt.strftime("%Y-%m"))
    last_day = calendar.monthrange(max_dt.year, max_dt.month)[1]
    if max_dt.day < last_day:
        out.add(max_dt.strftime("%Y-%m"))
    return out


def analyze_income(lf: pl.LazyFrame, inflow: str) -> dict:
    base = lf.filter(pl.col(inflow) > 0)

    summary = base.select(
        total=pl.col(inflow).sum(),
        n=pl.len(),
        mean=pl.col(inflow).mean(),
        median=pl.col(inflow).median(),
        mx=pl.col(inflow).max(),
        mn=pl.col(inflow).min(),
        distinct_cp=pl.col("counterparty_account").drop_nulls().n_unique(),
        distinct_desc=pl.col("transaction_description").drop_nulls().n_unique(),
    ).collect().row(0, named=True)

    monthly = (
        base.with_columns(month=pl.col("transaction_date").dt.strftime("%Y-%m"))
        .group_by("month")
        .agg(
            n=pl.len(),
            amount=pl.col(inflow).sum(),
            days=pl.col("transaction_date").dt.date().n_unique(),
        )
        .sort("month")
        .collect()
        .to_dicts()
    )
    # Бүрэн бус сар = хуанлийн хувьд бүтэн биш (эхний/сүүлийн сар тасархай).
    # Гүйлгээний өдрийн тоо цөөн байх нь хэвийн (данс lumpy байж болно).
    span = base.select(
        mn=pl.col("transaction_date").min(), mx=pl.col("transaction_date").max()
    ).collect().row(0, named=True)
    partial_months = _partial_months(span["mn"], span["mx"])
    for m in monthly:
        m["partial"] = m["month"] in partial_months

    full = [m["amount"] for m in monthly if not m["partial"]]
    amounts = [m["amount"] for m in monthly]
    summary["monthly"] = monthly
    summary["monthly_avg"] = sum(amounts) / len(amounts) if amounts else 0.0
    summary["monthly_avg_full"] = sum(full) / len(full) if full else summary["monthly_avg"]
    summary["n_full_months"] = len(full)
    summary["monthly_min"] = min(amounts) if amounts else 0.0
    summary["monthly_max"] = max(amounts) if amounts else 0.0
    summary["volatility_ratio"] = (
        summary["monthly_max"] / summary["monthly_min"] if amounts and summary["monthly_min"] else None
    )
    summary["volatility_ratio_full"] = (
        max(full) / min(full) if full and min(full) else None
    )

    # сарын хэдний өдөр орж ирдэг
    summary["by_day_of_month"] = (
        base.with_columns(dom=pl.col("transaction_date").dt.day())
        .group_by("dom")
        .agg(n=pl.len(), amount=pl.col(inflow).sum())
        .sort("dom")
        .collect()
        .to_dicts()
    )

    # долоо хоногийн өдөр
    summary["by_weekday"] = (
        base.with_columns(dow=pl.col("transaction_date").dt.weekday())
        .group_by("dow")
        .agg(n=pl.len(), amount=pl.col(inflow).sum())
        .sort("dow")
        .collect()
        .to_dicts()
    )

    # орлогын бүлэг (тайлбараар)
    summary["by_description_top"] = (
        base.group_by("transaction_description")
        .agg(n=pl.len(), amount=pl.col(inflow).sum())
        .sort("amount", descending=True)
        .head(15)
        .collect()
        .to_dicts()
    )

    summary["by_counterparty_top"] = (
        base.filter(pl.col("counterparty_account").is_not_null())
        .group_by("counterparty_account")
        .agg(n=pl.len(), amount=pl.col(inflow).sum())
        .sort("amount", descending=True)
        .head(15)
        .collect()
        .to_dicts()
    )
    return summary


# ---------------------------------------------------------------- зарлага

LOAN_PAT = r"(?i)(?:zeel|зээл|төлөлт|tololt|tolov|зээлийн)"
FEE_PAT = r"(?i)(?:хураамж|хүү|fee|шимтгэл|татвар)"


def analyze_expense(lf: pl.LazyFrame, outflow: str) -> dict:
    base = lf.filter(pl.col(outflow) > 0)

    summary = base.select(
        total=pl.col(outflow).sum(),
        n=pl.len(),
        mean=pl.col(outflow).mean(),
        median=pl.col(outflow).median(),
        mx=pl.col(outflow).max(),
        distinct_cp=pl.col("counterparty_account").drop_nulls().n_unique(),
    ).collect().row(0, named=True)

    # сар бүр давтагдаж байгаа (тогтмол) зарлага: ижил тайлбар ≥3 сард гарсан
    recurring = (
        base.with_columns(month=pl.col("transaction_date").dt.strftime("%Y-%m"))
        .group_by("transaction_description")
        .agg(n_months=pl.col("month").n_unique(), n=pl.len(), amount=pl.col(outflow).sum())
        .filter(pl.col("n_months") >= 3)
        .sort("amount", descending=True)
        .collect()
        .to_dicts()
    )
    summary["recurring"] = recurring
    summary["recurring_total"] = sum(r["amount"] for r in recurring)
    summary["variable_total"] = summary["total"] - summary["recurring_total"]

    # зээл
    loans = base.filter(pl.col("transaction_description").str.contains(LOAN_PAT))
    summary["loan"] = loans.select(
        total=pl.col(outflow).sum(), n=pl.len()
    ).collect().row(0, named=True)
    summary["loan_by_cp"] = (
        loans.group_by("counterparty_account")
        .agg(n=pl.len(), amount=pl.col(outflow).sum())
        .sort("amount", descending=True)
        .collect()
        .to_dicts()
    )
    summary["loan_tx"] = (
        loans.select(
            pl.col("transaction_date"),
            pl.col("transaction_description"),
            pl.col(outflow).alias("amount"),
            pl.col("counterparty_account"),
        )
        .sort("transaction_date")
        .collect()
        .to_dicts()
    )

    summary["fees"] = (
        base.filter(pl.col("transaction_description").str.contains(FEE_PAT))
        .select(total=pl.col(outflow).sum(), n=pl.len())
        .collect()
        .row(0, named=True)
    )

    summary["by_description_top"] = (
        base.group_by("transaction_description")
        .agg(n=pl.len(), amount=pl.col(outflow).sum())
        .sort("amount", descending=True)
        .head(15)
        .collect()
        .to_dicts()
    )
    return summary


# ---------------------------------------------------------------- үлдэгдэл

def analyze_balance(lf: pl.LazyFrame, inflow: str, outflow: str) -> dict:
    summary = lf.select(
        first_balance=pl.col("initial_balance").first(),
        last_balance=pl.col("final_balance").last(),
        min_balance=pl.col("final_balance").min(),
        max_balance=pl.col("final_balance").max(),
        avg_balance=pl.col("final_balance").mean(),
        median_balance=pl.col("final_balance").median(),
        total_inflow=pl.col(inflow).sum(),
        total_outflow=pl.col(outflow).sum(),
    ).collect().row(0, named=True)

    summary["net_cashflow"] = summary["total_inflow"] - summary["total_outflow"]
    summary["balance_delta"] = summary["last_balance"] - summary["first_balance"]
    summary["net_cashflow_positive"] = summary["net_cashflow"] > 0

    # өдрийн хамгийн бага үлдэгдэл → 0-д ойртсон өдрүүд
    daily = (
        lf.with_columns(d=pl.col("transaction_date").dt.date())
        .group_by("d")
        .agg(min_balance=pl.col("final_balance").min(), max_balance=pl.col("final_balance").max())
        .sort("d")
    )
    summary["days"] = daily.select(pl.len()).collect().row(0, named=True)["len"]
    summary["zero_balance_days"] = (
        daily.filter(pl.col("min_balance") <= 0).select(pl.len()).collect().row(0, named=True)["len"]
    )
    summary["low_balance_days_1k"] = (
        daily.filter(pl.col("min_balance") < 1000).select(pl.len()).collect().row(0, named=True)["len"]
    )
    summary["daily_balance"] = daily.collect().to_dicts()

    # сарын дундаж үлдэгдэл
    summary["monthly_avg_balance"] = (
        lf.with_columns(month=pl.col("transaction_date").dt.strftime("%Y-%m"))
        .group_by("month")
        .agg(avg_balance=pl.col("final_balance").mean(), min_balance=pl.col("final_balance").min())
        .sort("month")
        .collect()
        .to_dicts()
    )
    return summary


# ---------------------------------------------------------------- эрсдэл

GAMBLING_PAT = r"(?i)(?:bet|casino|мөрий|сугалаа|lottery|poker|ставка)"


def detect_risk(lf: pl.LazyFrame, inflow: str, outflow: str) -> dict:
    risk: dict = {}

    # round-trip: нэг харилцагч хоёр чиглэлд
    rt = (
        lf.filter(
            pl.col("counterparty_account").is_not_null()
            & (pl.col("counterparty_account") != "")
        )
        .group_by("counterparty_account")
        .agg(
            in_amt=pl.col(inflow).sum(),
            out_amt=pl.col(outflow).sum(),
            n_in=(pl.col(inflow) > 0).sum(),
            n_out=(pl.col(outflow) > 0).sum(),
        )
        .filter((pl.col("in_amt") > 0) & (pl.col("out_amt") > 0))
        .sort((pl.col("in_amt") + pl.col("out_amt")), descending=True)
        .collect()
        .to_dicts()
    )
    risk["round_trip"] = rt
    risk["round_trip_count"] = len(rt)

    # мөрийтэй тоглоом
    gambling = (
        lf.filter(pl.col("transaction_description").str.contains(GAMBLING_PAT))
        .group_by("transaction_description")
        .agg(n=pl.len(), amount=pl.col(outflow).sum())
        .sort("amount", descending=True)
        .collect()
        .to_dicts()
    )
    risk["gambling"] = gambling
    risk["gambling_count"] = len(gambling)

    # сүүлийн сар гэнэт их эргэлдсэн эсэх (бүрэн бус сарыг алгасна)
    monthly = (
        lf.with_columns(month=pl.col("transaction_date").dt.strftime("%Y-%m"))
        .group_by("month")
        .agg(
            turnover=(pl.col(inflow).sum() + pl.col(outflow).sum()),
            days=pl.col("transaction_date").dt.date().n_unique(),
        )
        .sort("month")
        .collect()
        .to_dicts()
    )
    for m in monthly:
        m["partial"] = m["month"] in _partial_months(
            lf.select(pl.col("transaction_date").min()).collect().item(),
            lf.select(pl.col("transaction_date").max()).collect().item(),
        )
    risk["monthly_turnover"] = monthly
    full = [m["turnover"] for m in monthly if not m["partial"]]
    if len(full) >= 2:
        prev_avg = sum(full[:-1]) / (len(full) - 1)
        risk["last_month_surge_ratio"] = (full[-1] / prev_avg) if prev_avg else None
        risk["surge_basis"] = f"{len(full)} бүрэн сар (сүүлийн сар vs өмнөх дундаж)"
    else:
        risk["last_month_surge_ratio"] = None
        risk["surge_basis"] = "бүрэн сар хангалтгүй"

    # том орлого → богино хугацаанд том зарлага (pass-through)
    big = lf.filter(
        (pl.col(inflow) > 0)
        & (pl.col(inflow) >= pl.col(inflow).max().over(pl.lit(1)) * 0.25)
    )
    risk["big_inflow_days"] = (
        big.with_columns(d=pl.col("transaction_date").dt.date())
        .group_by("d")
        .agg(
            big_in=pl.col(inflow).sum(),
            out_same_day=pl.col(outflow).sum(),
        )
        .sort("big_in", descending=True)
        .head(10)
        .collect()
        .to_dicts()
    )

    # өөрийн данс хоорондын шилжүүлэг (тайлбарт "данс"/"dans" гэсэн)
    risk["own_account_transfers"] = (
        lf.filter(pl.col("transaction_description").str.contains(r"(?i)(undsen dans|dansruu|дансруу)"))
        .group_by("transaction_description")
        .agg(n=pl.len(), amount=pl.col(outflow).sum())
        .sort("amount", descending=True)
        .collect()
        .to_dicts()
    )

    # зээлээр зээлээ төлөх: зээлийн орлого орсон өдөр зээлийн төлөлт гарсан эсэх
    loan_in = lf.filter(
        (pl.col(inflow) > 0) & pl.col("transaction_description").str.contains(LOAN_PAT)
    ).with_columns(d=pl.col("transaction_date").dt.date()).select("d").unique()
    loan_out = lf.filter(
        (pl.col(outflow) > 0) & pl.col("transaction_description").str.contains(LOAN_PAT)
    ).with_columns(d=pl.col("transaction_date").dt.date()).select("d").unique()
    both = loan_in.join(loan_out, on="d", how="inner").collect()
    risk["loan_to_loan_days"] = both.to_dicts()
    risk["loan_to_loan_count"] = both.height

    return risk


# ---------------------------------------------------------------- зан төлөв

HOSPITAL_PAT = r"(?i)(?:эмнэлэг|hospital|клиник|clinic|эмийн|pharmacy|эрүүл мэнд|оношилгоо)"


def profile_behavior(lf: pl.LazyFrame, outflow: str) -> dict:
    b: dict = {}

    b["hospital"] = (
        lf.filter(
            (pl.col(outflow) > 0) & pl.col("transaction_description").str.contains(HOSPITAL_PAT)
        )
        .select(n=pl.len(), amount=pl.col(outflow).sum(), months=pl.col("transaction_date").dt.strftime("%Y-%m").n_unique())
        .collect()
        .row(0, named=True)
    )

    b["top_merchants"] = (
        lf.filter((pl.col(outflow) > 0) & pl.col("counterparty_account").is_not_null())
        .group_by("counterparty_account")
        .agg(n=pl.len(), amount=pl.col(outflow).sum())
        .sort("amount", descending=True)
        .head(15)
        .collect()
        .to_dicts()
    )

    b["top_spend_descriptions"] = (
        lf.filter(pl.col(outflow) > 0)
        .group_by("transaction_description")
        .agg(n=pl.len(), amount=pl.col(outflow).sum())
        .sort("amount", descending=True)
        .head(20)
        .collect()
        .to_dicts()
    )

    # цагийн бүс: гүйлгээ ямар цагт хийгддэг (ажлын цаг / орой)
    b["by_hour"] = (
        lf.with_columns(h=pl.col("transaction_date").dt.hour())
        .group_by("h")
        .agg(n=pl.len())
        .sort("h")
        .collect()
        .to_dicts()
    )
    return b


# ---------------------------------------------------------------- нэгтгэл

def run(path: str | Path) -> dict:
    lf = load(path)
    direction = detect_direction(lf)
    inflow, outflow = direction["inflow"], direction["outflow"]

    span = lf.select(
        min_dt=pl.col("transaction_date").min(),
        max_dt=pl.col("transaction_date").max(),
        n=pl.len(),
    ).collect().row(0, named=True)

    return {
        "file": str(path),
        "meta": {
            "rows": span["n"],
            "min_date": str(span["min_dt"]),
            "max_date": str(span["max_dt"]),
            "inflow_col": inflow,
            "outflow_col": outflow,
            "direction_test": direction,
        },
        "income": analyze_income(lf, inflow),
        "expense": analyze_expense(lf, outflow),
        "balance": analyze_balance(lf, inflow, outflow),
        "risk": detect_risk(lf, inflow, outflow),
        "behavior": profile_behavior(lf, outflow),
    }


def _fmt(x) -> str:
    if x is None:
        return "-"
    if isinstance(x, float):
        return f"{x:,.0f}"
    return f"{x:,}" if isinstance(x, int) else str(x)


def print_summary(m: dict) -> None:
    meta, inc, exp, bal, risk = m["meta"], m["income"], m["expense"], m["balance"], m["risk"]
    print("=" * 78)
    print(f"  {m['file']}")
    print("=" * 78)
    print(f"  Мөр: {_fmt(meta['rows'])}   Хугацаа: {meta['min_date'][:10]} → {meta['max_date'][:10]}")
    print(f"  Чиглэл: орлого={meta['inflow_col']}, зарлага={meta['outflow_col']}")
    print(f"    (cr_neg={meta['direction_test']['cr_neg']}, dr_pos={meta['direction_test']['dr_pos']})")

    print("\n-- ОРЛОГО " + "-" * 66)
    print(f"  Нийт: {_fmt(inc['total'])}   Гүйлгээ: {_fmt(inc['n'])}")
    print(f"  Сарын дундаж (бүрэн {inc['n_full_months']} сар): {_fmt(inc['monthly_avg_full'])}"
          f"   [бүх сараар: {_fmt(inc['monthly_avg'])}]")
    print(f"  Медиан: {_fmt(inc['median'])}   Хэлбэлзэл (max/min, бүрэн сар): "
          f"{inc['volatility_ratio_full'] and round(inc['volatility_ratio_full'], 2)}")
    print(f"  Эх үүсвэр (данс): {_fmt(inc['distinct_cp'])}")
    for r in inc["monthly"]:
        tag = "  ← бүрэн бус" if r["partial"] else ""
        print(f"    {r['month']}  {_fmt(r['amount']):>16}  ({r['n']} гүйлгээ, {r['days']} өдөр){tag}")

    print("\n-- ЗАРЛАГА " + "-" * 66)
    print(f"  Нийт: {_fmt(exp['total'])}   Гүйлгээ: {_fmt(exp['n'])}")
    print(f"  Тогтмол: {_fmt(exp['recurring_total'])}   Хувьсах: {_fmt(exp['variable_total'])}")
    print(f"  Зээлийн төлөлт: {_fmt(exp['loan']['total'])} ({exp['loan']['n']} гүйлгээ)")
    print(f"  Зээл төлж буй данс: {len(exp['loan_by_cp'])}")

    print("\n-- ҮЛДЭГДЭЛ " + "-" * 66)
    print(f"  Эхний: {_fmt(bal['first_balance'])}   Эцсийн: {_fmt(bal['last_balance'])}")
    print(f"  Дундаж: {_fmt(bal['avg_balance'])}   Мин: {_fmt(bal['min_balance'])}   Макс: {_fmt(bal['max_balance'])}")
    print(f"  Цэвэр мөнгөн урсгал: {_fmt(bal['net_cashflow'])} ({'эерэг' if bal['net_cashflow_positive'] else 'сөрөг'})")
    print(f"  0 үлдэгдэлтэй өдөр: {bal['zero_balance_days']}   1мянгаас доош: {bal['low_balance_days_1k']}")

    print("\n-- ЭРСДЭЛ " + "-" * 68)
    print(f"  Round-trip харилцагч: {risk['round_trip_count']}")
    print(f"  Мөрийтэй тоглоом: {risk['gambling_count']}")
    print(f"  Сүүлийн сарын эргэлтийн өсөлт: {risk['last_month_surge_ratio'] and round(risk['last_month_surge_ratio'], 2)}x")
    print(f"  Зээл→зээл төлсөн өдөр: {risk['loan_to_loan_count']}")

    print("\n-- ЗАН ТӨЛӨВ " + "-" * 64)
    print(f"  Эмнэлэг: {_fmt(m['behavior']['hospital']['n'])} гүйлгээ, {_fmt(m['behavior']['hospital']['amount'])}")
    print("  Топ зарцуулалт:")
    for r in m["behavior"]["top_spend_descriptions"][:8]:
        print(f"    {_fmt(r['amount']):>16}  {str(r['transaction_description'])[:44]}")
    print()


def main() -> int:
    if len(sys.argv) < 2:
        print(__doc__)
        return 1
    path = sys.argv[1]
    out = None
    if "--json" in sys.argv:
        out = sys.argv[sys.argv.index("--json") + 1]

    metrics = run(path)
    print_summary(metrics)
    if out:
        Path(out).write_text(json.dumps(metrics, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
        print(f"JSON → {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())