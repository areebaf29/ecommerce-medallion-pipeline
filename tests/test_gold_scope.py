"""Gold scope: revenue tables count delivered orders only, the payment table counts every valid order.

The two scopes are easy to confuse, and swapping them would still reconcile against the
wrong denominator, so each one is pinned here on a batch that has one delivered and one
cancelled order.
"""
import sys, pathlib, csv
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent / "src"))
import pytest
from spark_session import get_spark
from bronze import run_bronze
from silver import run_silver
from gold import run_gold

H = ["order_id","customer_id","order_date","city","product","category","quantity","unit_price","discount_pct","payment_mode","order_status"]

def row(oid, **kw):
    r = dict(order_id=oid, customer_id="C1", order_date="2026-01-05", city="Pune", product="Desk Lamp", category="Home",
             quantity="2", unit_price="900", discount_pct="10", payment_mode="UPI", order_status="Delivered")
    r.update(kw); return r

def write(path, rows):
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, H); w.writeheader(); w.writerows(rows)

@pytest.fixture(scope="module")
def spark():
    s = get_spark("tests_gold_scope"); s.sparkContext.setLogLevel("ERROR"); yield s; s.stop()

def test_payment_table_covers_every_valid_order_but_revenue_tables_do_not(spark, tmp_path):
    land = tmp_path / "land"; land.mkdir()
    p = dict(land=str(land), b=str(tmp_path/"b"), ck=str(tmp_path/"ck"),
             sv=str(tmp_path/"sv"), sr=str(tmp_path/"sr"), g=str(tmp_path/"g"))

    # Same amount on both rows, so a wrong scope cannot hide behind arithmetic.
    write(land / "batch1.csv", [row("O1", order_status="Delivered"),
                                row("O2", order_status="Cancelled")])

    run_bronze(spark, p["land"], p["b"], p["ck"])
    ok, bad = run_silver(spark, p["b"], p["sv"], p["sr"])
    assert ok == 2 and bad == 0
    run_gold(spark, p["sv"], p["g"])

    delivered = 2 * 900 * (1 - 10 / 100)          # 1620.00
    both = delivered * 2                          # 3240.00

    city = spark.read.format("delta").load(f"{p['g']}/city_sales").collect()
    assert len(city) == 1
    assert city[0]["orders"] == 1
    assert city[0]["revenue"] == pytest.approx(delivered)

    pay = spark.read.format("delta").load(f"{p['g']}/payment_mode_analysis").collect()
    assert len(pay) == 1
    assert pay[0]["orders"] == 2
    assert pay[0]["gross_amount"] == pytest.approx(both)

    delivered_rows = spark.read.format("delta").load(f"{p['g']}/delivered_orders").collect()
    assert [r["order_id"] for r in delivered_rows] == ["O1"]
