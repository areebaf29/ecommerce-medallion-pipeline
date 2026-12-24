"""Rule boundaries, standardisation and rows that break more than one rule.

The other suite proves each rule fires. This one pins the edges: the discount
values that are allowed, the case handling that clean() is responsible for, and
the fact that a row failing two rules reports both.
"""
import sys, pathlib, csv
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent / "src"))
import pytest
from spark_session import get_spark
from bronze import run_bronze
from silver import run_silver

H = ["order_id","customer_id","order_date","city","product","category","quantity","unit_price","discount_pct","payment_mode","order_status"]


def row(oid, **kw):
    r = dict(order_id=oid, customer_id="C1", order_date="2026-01-05", city="Pune", product="Desk Lamp",
             category="Home", quantity="2", unit_price="900", discount_pct="10",
             payment_mode="UPI", order_status="Delivered")
    r.update(kw)
    return r


def write(path, rows):
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, H); w.writeheader(); w.writerows(rows)


@pytest.fixture(scope="module")
def spark():
    s = get_spark("tests_edges"); s.sparkContext.setLogLevel("ERROR"); yield s; s.stop()


def run(spark, tmp_path, rows):
    land = tmp_path / "land"; land.mkdir(exist_ok=True)
    write(land / "batch.csv", rows)
    p = dict(land=str(land), b=str(tmp_path / "b"), ck=str(tmp_path / "ck"),
             sv=str(tmp_path / "sv"), sr=str(tmp_path / "sr"))
    run_bronze(spark, p["land"], p["b"], p["ck"])
    ok, bad = run_silver(spark, p["b"], p["sv"], p["sr"])
    good = {r.order_id for r in spark.read.format("delta").load(p["sv"]).collect()}
    rejected = {r.order_id: r.rejection_reasons for r in spark.read.format("delta").load(p["sr"]).collect()}
    return ok, bad, good, rejected


def test_discount_boundaries_zero_and_hundred_are_allowed(spark, tmp_path):
    ok, bad, good, rejected = run(spark, tmp_path, [
        row("D0", discount_pct="0"),
        row("D100", discount_pct="100"),
        row("D101", discount_pct="101"),
        row("DNEG", discount_pct="-1"),
    ])
    assert good == {"D0", "D100"}
    assert rejected["D101"] == "R4_invalid_discount"
    assert rejected["DNEG"] == "R4_invalid_discount"


def test_a_row_breaking_two_rules_reports_both_reasons(spark, tmp_path):
    ok, bad, good, rejected = run(spark, tmp_path, [row("TWO", city="", quantity="0")])
    reasons = rejected["TWO"]
    assert "R1_missing_city" in reasons
    assert "R2_invalid_quantity" in reasons


def test_payment_mode_is_standardised_before_the_rule_runs(spark, tmp_path):
    # clean() maps any casing of UPI to "UPI" and title-cases the rest, so only a
    # genuinely unknown mode should be rejected.
    ok, bad, good, rejected = run(spark, tmp_path, [
        row("P_UPI", payment_mode="upi"),
        row("P_CARD", payment_mode="credit card"),
        row("P_COD", payment_mode="cash on delivery"),
        row("P_ODD", payment_mode="Crypto"),
    ])
    assert good == {"P_UPI", "P_CARD", "P_COD"}
    assert rejected["P_ODD"] == "R6_unknown_payment_mode"


def test_city_whitespace_is_treated_as_missing(spark, tmp_path):
    ok, bad, good, rejected = run(spark, tmp_path, [row("C_BLANK", city="   ")])
    assert rejected["C_BLANK"] == "R1_missing_city"


def test_order_amount_is_rounded_to_two_places(spark, tmp_path):
    ok, bad, good, rejected = run(spark, tmp_path, [row("AMT", quantity="3", unit_price="19.99", discount_pct="12.5")])
    p = tmp_path
    amt = (spark.read.format("delta").load(str(p / "sv")).filter("order_id = 'AMT'").collect()[0].order_amount)
    assert round(amt, 2) == 52.47


def test_gold_reconciles_a_batch_with_nothing_delivered(spark, tmp_path):
    # Every row is Cancelled, so the delivered revenue tables are empty and their
    # SUM is NULL. That used to raise a TypeError inside reconcile().
    from gold import run_gold
    land = tmp_path / "land"; land.mkdir(exist_ok=True)
    write(land / "batch.csv", [row("C1", order_status="Cancelled"), row("C2", order_status="Returned")])
    p = dict(land=str(land), b=str(tmp_path / "b"), ck=str(tmp_path / "ck"),
             sv=str(tmp_path / "sv"), sr=str(tmp_path / "sr"), g=str(tmp_path / "g"))
    run_bronze(spark, p["land"], p["b"], p["ck"])
    ok, bad = run_silver(spark, p["b"], p["sv"], p["sr"])
    assert ok == 2 and bad == 0
    res = run_gold(spark, p["sv"], p["g"])
    assert res["silver_delivered_revenue"] == 0.0
    assert res["city_sales"] == 0.0 and res["city_sales_ok"] is True
    assert res["payment_mode_analysis_ok"] is True
