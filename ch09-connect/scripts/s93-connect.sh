#!/usr/bin/env bash
# 책 9.3.1 카프카 커넥트 실행하기의 REST 확인과 9.3.2 파일 소스/파일 싱크.
# 사전: gradlew.bat composeUp  (브로커 + Connect, http://localhost:8083)
set -euo pipefail

# Git Bash는 /tmp 같은 인자를 docker.exe에 넘기기 전에 Windows 경로로 바꾼다.
dexec() { MSYS_NO_PATHCONV=1 docker exec "$@"; }

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
PAYLOAD="$(cd "$(dirname "$0")/payload" && pwd)"
CONNECT="${CONNECT_URL:-http://localhost:8083}"

if ! curl -fsS "$CONNECT/" >/dev/null; then
    echo "Connect REST가 응답하지 않습니다. gradlew.bat composeUp 으로 kdg 스택을 올리세요."
    exit 1
fi

echo "== curl $CONNECT/ =="
curl -fsS "$CONNECT/"
echo
echo "== curl $CONNECT/connector-plugins =="
curl -fsS "$CONNECT/connector-plugins"
echo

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

delete_connector load-kafka-config
delete_connector dump-kafka-config

post_connector "$PAYLOAD/load-kafka-config.json"
wait_running load-kafka-config

post_connector "$PAYLOAD/dump-kafka-config.json"
wait_running dump-kafka-config

echo "== sink file copy-of-server-properties =="
ok=0
for _ in $(seq 1 20); do
    if dexec kdg-single-connect test -s /tmp/connect-work/copy-of-server-properties; then
        ok=1
        break
    fi
    sleep 2
done
if [ "$ok" -ne 1 ]; then
    echo "싱크 파일이 만들어지지 않았습니다."
    exit 1
fi
dexec kdg-single-connect wc -l /tmp/connect-work/copy-of-server-properties

echo "== curl -X DELETE dump-kafka-config =="
delete_connector dump-kafka-config
echo "s93-connect ok"
