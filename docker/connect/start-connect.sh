#!/bin/bash
# Kafka Connect distributed worker. 플러그인이 없으면 Confluent Hub zip을 받는다.
set -euo pipefail

PLUGIN_ROOT=/opt/connect-plugins
JDBC_VERSION=10.9.10
ELASTICSEARCH_VERSION=15.1.5
MYSQL_DRIVER_VERSION=8.4.0

install_hub_zip() {
    local artifact="$1"
    local version="$2"
    local dest="$3"
    local stamp="$dest/.installed-$version"
    if [ -f "$stamp" ]; then
        return
    fi
    local zip="/tmp/${artifact}-${version}.zip"
    local url="https://hub-downloads.confluent.io/api/plugins/confluentinc/${artifact}/versions/${version}/confluentinc-${artifact}-${version}.zip"
    echo "downloading ${artifact} ${version}"
    rm -rf "$dest"
    mkdir -p "$dest"
    wget -O "$zip" "$url"
    unzip -q "$zip" -d "$dest"
    rm -f "$zip"
    local nested
    nested="$(find "$dest" -mindepth 1 -maxdepth 1 -type d | head -n 1)"
    if [ -n "$nested" ] && [ -f "$nested/manifest.json" ]; then
        mv "$nested"/* "$dest"/
        rmdir "$nested"
    fi
    touch "$stamp"
}

mkdir -p "$PLUGIN_ROOT"
install_hub_zip kafka-connect-jdbc "$JDBC_VERSION" "$PLUGIN_ROOT/jdbc"
mysql_jar="$PLUGIN_ROOT/jdbc/lib/mysql-connector-j-${MYSQL_DRIVER_VERSION}.jar"
if [ ! -f "$mysql_jar" ]; then
    mkdir -p "$PLUGIN_ROOT/jdbc/lib"
    echo "downloading mysql-connector-j ${MYSQL_DRIVER_VERSION}"
    wget -O "$mysql_jar" \
        "https://repo1.maven.org/maven2/com/mysql/mysql-connector-j/${MYSQL_DRIVER_VERSION}/mysql-connector-j-${MYSQL_DRIVER_VERSION}.jar"
fi
install_hub_zip kafka-connect-elasticsearch "$ELASTICSEARCH_VERSION" "$PLUGIN_ROOT/elasticsearch"

export JAVA_HOME="${JAVA_HOME:-/opt/java/openjdk}"
export KAFKA_HEAP_OPTS="${KAFKA_HEAP_OPTS:--Xms256M -Xmx512M}"

# 책의 file 커넥터는 워커 cwd 기준 config/server.properties 를 읽는다.
work=/tmp/connect-work
mkdir -p "$work/config"
cp /opt/kafka/config/server.properties "$work/config/server.properties"
cd "$work"
exec /opt/kafka/bin/connect-distributed.sh /opt/kafka/config/kdg-connect-distributed.properties
