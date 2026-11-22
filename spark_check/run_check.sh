set -e

LOAD_DATE="${1:-2026-03-06}"
SPARK_ROOT="/home/student/study/store_hse/spark"

cd "$SPARK_ROOT/raw/customers"
bash customers.sh
cd "$SPARK_ROOT/raw/orders"
bash orders.sh --load-date "$LOAD_DATE"
cd "$SPARK_ROOT/raw/payments"
bash payments.sh --load-date "$LOAD_DATE"
cd "$SPARK_ROOT/raw/events"
bash events.sh --load-date "$LOAD_DATE"
cd "$SPARK_ROOT/raw/products"
bash products.sh
cd "$SPARK_ROOT/raw/product_categories"
bash product_categories.sh
cd "$SPARK_ROOT/raw/order_items"
bash order_items.sh
cd "$SPARK_ROOT/staging/stg_orders"
bash stg_orders.sh --load-date "$LOAD_DATE"
cd "$SPARK_ROOT/staging/stg_payments"
bash stg_payments.sh --load-date "$LOAD_DATE"
cd "$SPARK_ROOT/intermediate/int_orders_with_payments"
bash int_orders_with_payments.sh --load-date "$LOAD_DATE"
cd "$SPARK_ROOT/marts/fct_orders"
bash fct_orders.sh --load-date "$LOAD_DATE"
cd /home/student/study/store_hse
spark-submit \
  --master spark://spark-master:7077 \
  --name check-homework-2 \
  --deploy-mode client \
  --conf spark.executor.instances=1 \
  --conf spark.executor.cores=1 \
  --conf spark.executor.memory=1g \
  --conf spark.driver.memory=1g \
  --conf spark.dynamicAllocation.enabled=false \
  spark_check/check.py --load-date "$LOAD_DATE"
