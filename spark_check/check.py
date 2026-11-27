import argparse
import os
from datetime import date, datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


BUCKET = "de-course"

spark = (
    SparkSession.builder
    .config("spark.hadoop.fs.s3a.endpoint", os.environ.get("MINIO_ENDPOINT"))
    .config("spark.hadoop.fs.s3a.access.key", os.environ.get("MINIO_ROOT_USER"))
    .config("spark.hadoop.fs.s3a.secret.key", os.environ.get("MINIO_ROOT_PASSWORD"))
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .getOrCreate()
)

parser = argparse.ArgumentParser()
parser.add_argument("--load-date", required=True)
args = parser.parse_args()

load_date = datetime.strptime(args.load_date, "%Y-%m-%d").date()
start_date = load_date - timedelta(days=3)


def read(path):
    return spark.read.parquet(f"s3a://{BUCKET}/{path}")


def check_unique(df, columns):
    assert df.groupBy(*columns).count().filter(F.col("count") > 1).count() == 0


customers = read("raw/customers")
products = read("raw/products")
product_categories = read("raw/product_categories")
order_items = read("raw/order_items")
orders = read("raw/orders")
payments = read("raw/payments")
events = read("raw/events")

assert customers.count() > 0
assert products.count() > 0
assert product_categories.count() > 0
assert order_items.count() > 0
assert orders.count() > 0
assert payments.count() > 0
assert events.count() > 0

check_unique(customers, ["customer_id"])
check_unique(products, ["product_id"])
check_unique(product_categories, ["category_id"])
check_unique(order_items, ["order_id", "product_id"])
check_unique(orders, ["order_id"])
check_unique(payments, ["payment_id"])
check_unique(events, ["event_id"])

assert payments.filter(F.col("paid_at").isNull()).count() > 0
assert orders.filter(F.col("order_created_dt").isNull()).count() == 0
assert events.filter(F.col("event_dt").isNull()).count() == 0

stg_orders = read("staging/stg_orders")
stg_payments = read("staging/stg_payments")

assert stg_orders.columns == [
    "order_id",
    "customer_id",
    "ordered_at",
    "order_status",
    "order_amount",
    "is_test_order",
    "order_date",
]
assert stg_payments.columns == [
    "payment_id",
    "order_id",
    "paid_at",
    "payment_status",
    "amount",
    "is_refund",
    "paid_dt",
]
assert dict(stg_orders.dtypes)["ordered_at"] == "timestamp"
assert dict(stg_orders.dtypes)["order_date"] == "date"
assert dict(stg_orders.dtypes)["is_test_order"] == "boolean"
assert dict(stg_payments.dtypes)["is_refund"] == "boolean"

orders_window = orders.filter(
    (F.col("order_created_dt") >= start_date)
    & (F.col("order_created_dt") < load_date)
)
payments_window = payments.filter(
    (
        (F.col("paid_dt") >= start_date)
        & (F.col("paid_dt") < load_date)
    )
    | F.col("paid_dt").isNull()
)
stg_orders_window = stg_orders.filter(
    (F.col("order_date") >= start_date)
    & (F.col("order_date") < load_date)
)
stg_payments_window = stg_payments.filter(
    (
        (F.col("paid_dt") >= start_date)
        & (F.col("paid_dt") < load_date)
    )
    | F.col("paid_dt").isNull()
)

assert orders_window.count() == stg_orders_window.count()
assert payments_window.count() == stg_payments_window.count()
check_unique(stg_orders_window, ["order_id"])
check_unique(stg_payments_window, ["payment_id"])

int_orders = read("intermediate/int_orders_with_payments")
int_window = int_orders.filter(
    (F.col("order_date") >= start_date)
    & (F.col("order_date") < load_date)
)

assert int_orders.columns == [
    "order_id",
    "customer_id",
    "ordered_at",
    "order_status",
    "order_amount",
    "is_test_order",
    "successful_payments_count",
    "paid_amount",
    "refunded_amount",
    "net_paid_amount",
    "first_paid_at",
    "is_confirmed",
    "success_operations_count",
    "failed_operations_count",
    "pending_operations_count",
    "order_date",
]
assert int_window.count() == stg_orders_window.count()
check_unique(int_window, ["order_id"])

order_without_payment = int_window.filter(
    F.col("successful_payments_count") == 0
).first()
assert order_without_payment is not None
assert order_without_payment["paid_amount"] == 0
assert order_without_payment["net_paid_amount"] == 0
assert order_without_payment["first_paid_at"] is None
assert order_without_payment["is_confirmed"] is False

returned_order = int_window.filter(F.col("order_id") == 107).first()
if returned_order is not None:
    refund_date = date(2026, 3, 5)
    expected_refund = 700 if start_date <= refund_date < load_date else 0
    assert returned_order["paid_amount"] == 700
    assert returned_order["refunded_amount"] == expected_refund
    assert returned_order["net_paid_amount"] == 700 - expected_refund

fct_orders = read("marts/fct_orders")
fct_window = fct_orders.filter(
    (F.col("order_date") >= start_date)
    & (F.col("order_date") < load_date)
)

assert fct_orders.columns == [
    "order_id",
    "customer_id",
    "ordered_at",
    "order_status",
    "order_amount",
    "paid_amount",
    "refunded_amount",
    "net_paid_amount",
    "successful_payments_count",
    "first_paid_at",
    "is_confirmed",
    "order_date",
]
assert fct_window.count() == int_window.filter(~F.col("is_test_order")).count()
check_unique(fct_window, ["order_id"])

expected_fct = (
    int_window
    .filter(~F.col("is_test_order"))
    .select(*fct_orders.columns)
)

assert expected_fct.exceptAll(fct_window).count() == 0
assert fct_window.exceptAll(expected_fct).count() == 0

print("Все проверки пройдены")
