#!/usr/bin/env bash
# 책 9.3.3 MySQL -> Kafka -> Elasticsearch.
# Connect 는 kdg 스택(composeUp)에 있고, MySQL/Elasticsearch 는 이 스크립트가 별도 Compose 로 올린다.
# 책의 127.0.0.1 / localhost 는 워커가 컨테이너 안에 있으므로 mysql, elasticsearch 서비스 이름이다.
# 책의 type.name=mysql-data 는 커넥터 11 부터 제거되어 payload 에 넣지 않는다.
set -euo pipefail

# Git Bash는 /opt 같은 인자를 docker.exe에 넘기기 전에 Windows 경로로 바꾼다.
dexec() { MSYS_NO_PATHCONV=1 docker exec "$@"; }

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
PAYLOAD="$(cd "$(dirname "$0")/payload" && pwd)"
CONNECT="${CONNECT_URL:-http://localhost:8083}"
COMPOSE=(docker compose -p kdg-ch09-external -f "$ROOT/docker/ch09/compose-ch09-mysql-elasticsearch.yml")

if ! curl -fsS "$CONNECT/" >/dev/null; then
    echo "Connect REST가 응답하지 않습니다. gradlew.bat composeUp 으로 kdg 스택을 올리세요."
    exit 1
fi
if ! docker network inspect kdg_default >/dev/null 2>&1; then
    echo "kdg_default 네트워크가 없습니다. gradlew.bat composeUp 을 먼저 실행하세요."
    exit 1
fi

echo "== external compose up (mysql, elasticsearch) =="
"${COMPOSE[@]}" up -d --wait

echo "== mysql login rows =="
dexec kdg-ch09-mysql mysql -uroot test -e \
    "INSERT INTO login (username, login_time) SELECT 'gwenshap', NOW() WHERE NOT EXISTS (SELECT 1 FROM login WHERE username = 'gwenshap'); \
     INSERT INTO login (username, login_time) SELECT 'tpalino', NOW() WHERE NOT EXISTS (SELECT 1 FROM login WHERE username = 'tpalino'); \
     SELECT username, login_time FROM login;"

delete_connector() {
    local name="$1"
    local code
    code="$(curl -sS -o /dev/null -w "%{http_code}" -X DELETE "$CONNECT/connectors/$name" || true)"
    echo "DELETE $name -> HTTP ${code}"
}

post_connector() {
    local file="$1"
    local body code
    body="$(mktemp)"
    code="$(curl -sS -o "$body" -w "%{http_code}" -X POST \
        -H "Content-Type: application/json" \
        --data @"$file" \
        "$CONNECT/connectors")"
    echo "== POST $(basename "$file") HTTP ${code} =="
    cat "$body"
    echo
    rm -f "$body"
    if [ "$code" -lt 200 ] || [ "$code" -ge 300 ]; then
        exit 1
    fi
}

wait_running() {
    local name="$1"
    local i body running
    body=""
    for i in $(seq 1 40); do
        body="$(curl -fsS "$CONNECT/connectors/$name/status")"
        if echo "$body" | grep -q '"state":"FAILED"'; then
            echo "$body"
            docker logs --tail 80 kdg-single-connect || true
            echo "connector $name FAILED"
            exit 1
        fi
        running="$(echo "$body" | grep -o '"state":"RUNNING"' | wc -l | tr -d ' ')"
        if [ "$running" -ge 2 ]; then
            echo "== $name RUNNING =="
            echo "$body"
            echo
            return
        fi
        sleep 2
    done
    echo "$body"
    echo "connector $name 가 RUNNING 이 되지 않았습니다."
    exit 1
}

echo "== curl PUT connector-plugins/JdbcSourceConnector/config/validate =="
curl -fsS -X PUT \
    -H "Content-Type: application/json" \
    --data @"$PAYLOAD/jdbc-source-validate.json" \
    "$CONNECT/connector-plugins/JdbcSourceConnector/config/validate" \
    | python -c "import json,sys; d=json.load(sys.stdin); print('validate error_count', d.get('error_count'))"

delete_connector mysql-login-connector
post_connector "$PAYLOAD/mysql-login-connector.json"
wait_running mysql-login-connector

echo "== kafka-console-consumer mysql.login (책의 --new 는 제거된 플래그) =="
dexec kdg-single-kafka /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server localhost:9092 \
    --topic mysql.login \
    --from-beginning \
    --max-messages 1 \
    --timeout-ms 30000

echo "== curl http://localhost:9200/ =="
curl -fsS http://localhost:9200/
echo

delete_connector elastic-login-connector
post_connector "$PAYLOAD/elastic-login-connector.json"
wait_running elastic-login-connector

echo "== curl localhost:9200/_cat/indices?v =="
curl -fsS "http://localhost:9200/_cat/indices?v"
echo

dexec kdg-ch09-mysql mysql -uroot test -e \
    "INSERT INTO login (username, login_time) SELECT 'nnarkede', NOW() WHERE NOT EXISTS (SELECT 1 FROM login WHERE username = 'nnarkede');"

echo "== curl mysql.login/_search =="
found=0
for _ in $(seq 1 30); do
    if curl -fsS "http://localhost:9200/mysql.login/_search?q=username:nnarkede&pretty=true" | tee /tmp/kdg-es-search.json | grep -q nnarkede; then
        found=1
        break
    fi
    sleep 2
done
if [ "$found" -ne 1 ]; then
    echo "Elasticsearch 에서 nnarkede 를 찾지 못했습니다."
    cat /tmp/kdg-es-search.json || true
    exit 1
fi

echo "== curl mysql.login/_search?pretty=true =="
curl -fsS "http://localhost:9200/mysql.login/_search?pretty=true"
echo
echo "s933-mysql-elasticsearch ok"
