set -e

LOAD_DATE="${1:-2026-03-06}"

docker compose -f compose.spark.yaml exec ubuntu-vm \
  bash /home/student/study/store_hse/spark_check/run_check.sh "$LOAD_DATE"

docker compose -f compose.spark.yaml exec ubuntu-vm \
  bash /home/student/study/store_hse/spark_check/run_check.sh "$LOAD_DATE"
