set -e

cd "$(dirname "${BASH_SOURCE[0]}")/.."

if [[ $# -eq 0 ]]; then
  set -- 2026-03-05 2026-03-06
fi

for LOAD_DATE in "$@"; do
  if [[ "$PWD" == /home/student/study/store_hse ]]; then
    bash spark_check/run_check.sh --load-date "$LOAD_DATE"
  else
    docker compose -f compose.spark.yaml exec -T ubuntu-vm \
      bash /home/student/study/store_hse/spark_check/run_check.sh --load-date "$LOAD_DATE"
  fi
done
