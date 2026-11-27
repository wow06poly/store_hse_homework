set -e

BASE_DIR="/home/student/study/store_hse"
SPARK_ROOT="$BASE_DIR/spark"
LOAD_DATE=""
LOG_FILE="$BASE_DIR/spark_check/checks.log"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --load-date|--log-file)
      if [[ $# -lt 2 || -z "$2" || "$2" == --* ]]; then
        echo "Не указано значение для $1" >&2
        exit 2
      fi
      if [[ "$1" == --load-date ]]; then
        LOAD_DATE="$2"
      else
        LOG_FILE="$2"
      fi
      shift 2
      ;;
    *)
      echo "Неизвестный аргумент: $1" >&2
      exit 2
      ;;
  esac
done

if [[ ! "$LOAD_DATE" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]]; then
  echo "Укажи --load-date ГГГГ-ММ-ДД" >&2
  exit 2
fi

RUN_ID="$(date -u +%Y%m%dT%H%M%S)-$$"
log_status() {
  printf 'run_id=%s load_date=%s status=%s\n' "$RUN_ID" "$LOAD_DATE" "$1" >> "$LOG_FILE"
}

log_status START
trap 'status=$?; if [[ "$status" -eq 0 ]]; then log_status PASSED; else log_status FAILED; fi; exit "$status"' EXIT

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
cd "$BASE_DIR"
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
