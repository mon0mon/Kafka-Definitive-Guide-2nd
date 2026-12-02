#!/usr/bin/env bash
# 9.3.3 MySQL / Elasticsearch 만 내린다. kdg 브로커와 Connect 는 그대로 둔다.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
docker compose -p kdg-ch09-external -f "$ROOT/docker/ch09/compose-ch09-mysql-elasticsearch.yml" down
echo "kdg-ch09-external down. 볼륨은 남습니다."
