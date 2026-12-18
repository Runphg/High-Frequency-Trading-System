#!/usr/bin/env bash
# 스레드 수를 바꿔 가며 worker를 실행하고, 결과를 results/thread_scaling.csv에 모은다.
#
# 실행 전 준비
#   1. docker compose up -d
#   2. 다른 터미널에서 python3 scripts/producer.py
#
# 실행: ./scripts/run_experiment.sh
# 바꿀 수 있는 값: THREADS="1 2 4" BATCH_SIZE=5000 BATCHES=20 ./scripts/run_experiment.sh

set -euo pipefail
cd "$(dirname "$0")/.."

if [ ! -f .env ]; then
  echo ".env 파일이 없습니다. cp .env.example .env 후 비밀번호를 설정하세요."
  exit 1
fi
set -a
. ./.env
set +a

THREADS=${THREADS:-"1 2 4 8 10 16"}
BATCH_SIZE=${BATCH_SIZE:-5000}
BATCHES=${BATCHES:-20}

mkdir -p results/logs
OUT=results/thread_scaling.csv
echo "threads,batch_size,batches,avg_compute_ms,avg_db_ms" > "$OUT"

for t in $THREADS; do
  echo "=== 스레드 ${t}개 ==="
  ./build/worker "$t" "$BATCH_SIZE" "$BATCHES" | tee "results/logs/threads_${t}.log"
  grep '^RESULT,' "results/logs/threads_${t}.log" | cut -d, -f2- >> "$OUT"
done

echo
echo "저장: $OUT"
cat "$OUT"
