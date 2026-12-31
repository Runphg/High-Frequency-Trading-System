#!/bin/bash
# 테이블을 만들고 worker 계정의 권한을 INSERT만 남긴다. MySQL 컨테이너 안에서 실행한다.
#
# 데이터가 없는 상태로 컨테이너를 처음 띄우면 자동으로 실행된다.
# 이미 쓰던 데이터베이스에는 한 번 직접 실행한다. 기존 기록은 그대로 남는다.
#   docker compose exec mysql /docker-entrypoint-initdb.d/setup.sh

set -euo pipefail

SCHEMA=${SCHEMA:-/opt/risk/schema.sql}
export MYSQL_PWD="$MYSQL_ROOT_PASSWORD"

mysql -uroot "$MYSQL_DATABASE" < "$SCHEMA"

# mysql 이미지는 MYSQL_USER에게 데이터베이스의 모든 권한을 준다. 모두 거둔 뒤 필요한 것만 준다.
mysql -uroot <<SQL
REVOKE ALL PRIVILEGES, GRANT OPTION FROM '${MYSQL_USER}'@'%';
GRANT INSERT ON \`${MYSQL_DATABASE}\`.tick_var TO '${MYSQL_USER}'@'%';
GRANT INSERT ON \`${MYSQL_DATABASE}\`.risk_batch_log TO '${MYSQL_USER}'@'%';
SHOW GRANTS FOR '${MYSQL_USER}'@'%';
SQL
