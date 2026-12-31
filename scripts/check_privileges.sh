#!/usr/bin/env bash
# worker 계정으로 기록을 읽고, 고치고, 지워 보고 모두 거부되는지 확인한다.
#
# 주의: 권한이 줄지 않은 상태라면 시도한 명령이 실제로 실행될 수 있다.
#       그래서 먼저 계정 권한을 확인하고, INSERT 말고 다른 권한이 있으면 시도하지 않고 멈춘다.
#
# 실행: ./scripts/check_privileges.sh   (docker compose up -d 이후)

set -euo pipefail
cd "$(dirname "$0")/.."

if [ -f .env ]; then
  set -a
  . ./.env
  set +a
fi

# worker 계정으로 SQL을 실행하는 명령
worker_sql() {
  if [ -n "${MYSQL_CLI:-}" ]; then
    MYSQL_PWD="$MYSQL_PASSWORD" $MYSQL_CLI -u"$MYSQL_USER" -N "$MYSQL_DATABASE" -e "$1" 2>&1
  else
    docker compose exec -T -e MYSQL_PWD="$MYSQL_PASSWORD" mysql \
      mysql -h127.0.0.1 -u"$MYSQL_USER" -N "$MYSQL_DATABASE" -e "$1" 2>&1
  fi
}

if ! grants=$(worker_sql "SHOW GRANTS"); then
  echo "worker 계정으로 접속하지 못했습니다: $grants"
  exit 1
fi
extra=$(printf '%s\n' "$grants" | grep -v '^GRANT USAGE ON' | grep -v '^GRANT INSERT ON' || true)
if [ -n "$extra" ]; then
  echo "INSERT 말고 다른 권한이 남아 있어 멈춥니다. db/setup.sh를 먼저 실행하세요."
  printf '%s\n' "$extra"
  exit 1
fi

fail=0

# 되어야 하는 일: 기록 추가 (확인용이라 ROLLBACK으로 되돌린다)
if out=$(worker_sql "START TRANSACTION; INSERT INTO tick_var (run_id, batch_no, symbol, price, volume, position_value, var_99) VALUES ('check', 0, 'TEST', 1, 1, 1, 0); ROLLBACK;"); then
  echo "허용  기록 추가 (INSERT)"
else
  echo "실패  기록 추가가 거부됐습니다: $out"
  fail=1
fi

# 막혀야 하는 일
denied=0
total=0
while IFS='|' read -r name sql; do
  total=$((total + 1))
  if out=$(worker_sql "$sql" < /dev/null); then
    echo "실패  $name: 막히지 않았습니다"
    fail=1
  elif printf '%s' "$out" | grep -Eq 'ERROR (1142|1044|1227|1143)'; then
    echo "거부  $name"
    denied=$((denied + 1))
  else
    echo "실패  $name: 권한 때문이 아닌 오류입니다: $out"
    fail=1
  fi
done <<'LIST'
기록 조회 (SELECT)|SELECT * FROM tick_var LIMIT 1
기록 수정 (UPDATE)|UPDATE tick_var SET var_99 = 0
기록 삭제 (DELETE)|DELETE FROM tick_var
전체 비우기 (TRUNCATE)|TRUNCATE TABLE tick_var
구조 변경 (ALTER)|ALTER TABLE tick_var ADD COLUMN x INT
테이블 삭제 (DROP)|DROP TABLE tick_var
LIST

echo
echo "거부 ${denied}/${total}"
exit $fail
