# Kafka The Definitive Guide 2nd — 학습용 예제

책 챕터별 Gradle 서브프로젝트입니다. `run`이 Docker Compose로 Kafka를 먼저 올립니다.

설정 상세는 [docs/configuration.md](docs/configuration.md)를 봅니다. Avro의 GenericRecord, SpecificRecord, Kotlin 처리와 자바 호환은 [avro-serializer-kotlin.md](ch03-producer/src/main/kotlin/xyz/mon0mon/ch03/s05_serializer/avro-serializer-kotlin.md)를 봅니다. 세 타입의 시리얼라이저 짝과 `specific.avro.reader`는 [avro-record-types.md](ch03-producer/src/main/kotlin/xyz/mon0mon/ch03/s05_serializer/avro-record-types.md)를 봅니다. Schema Registry 등록과 조회는 [schema-registry.md](ch03-producer/src/main/kotlin/xyz/mon0mon/ch03/s05_serializer/schema-registry.md)를 봅니다.

## 필요 환경

- JDK 25 (없으면 Gradle toolchain이 받습니다)
- Docker Desktop

## 바로 실행

```bat
gradlew.bat :ch03-producer:run
```

macOS / Linux:

```bash
./gradlew :ch03-producer:run
```

1. 싱글 브로커(`localhost:9092`)가 뜹니다.
2. 기본 `run`은 §3.3 Current입니다. `CustomerCountry`로 fire-and-forget, 동기, 비동기 전송을 한 번씩 합니다.
3. 컨테이너는 그대로 둡니다. UI: http://localhost:9080

책 코드와 4.4 권장 코드를 나눠 실행하려면:

```bat
gradlew.bat :ch03-producer:runS02Book
gradlew.bat :ch03-producer:runS02Current
gradlew.bat :ch03-producer:runS03Book
gradlew.bat :ch03-producer:runS03Current
gradlew.bat :ch03-producer:runS05Book
gradlew.bat :ch03-producer:runS05Current
gradlew.bat :ch03-producer:runS06Book
gradlew.bat :ch03-producer:runS06Current
gradlew.bat :ch03-producer:runS07Book
gradlew.bat :ch03-producer:runS07Current
gradlew.bat :ch03-producer:runS08Book
gradlew.bat :ch03-producer:runS08Current
```

스키마 변경 호환성 테스트는 Docker가 떠 있는 상태에서 Testcontainers로 브로커와 Schema Registry를 띄웁니다.

```bat
gradlew.bat :ch03-producer:test --tests xyz.mon0mon.ch03.s05_serializer.SchemaCompatibilityTest
```

내리기:

```bat
gradlew.bat composeDownForced
```

## 모듈

| 경로 | 역할 |
|------|------|
| `common` | bootstrap 주소, producer 기본 Properties |
| `ch03-producer` | 3장 Producer. 절마다 `Book*` / `Current*` |
| `ch09-connect` | 9.3 Connect. `s932FileSourceSink`, `s933MysqlToElasticsearch`, `s933Down` |
| `docker/compose-single.yml` | KRaft 1노드 + Schema Registry + UI (9092 / 8081 / 9080) |
| `docker/compose-connect.yml` | 싱글 스택 Kafka Connect (8083). `composeUp`에 포함 |
| `docker/ch09/compose-ch09-mysql-elasticsearch.yml` | 9.3.3 MySQL + Elasticsearch. `kdg` Gradle 밖. `:ch09-connect:s933MysqlToElasticsearch`가 기동 |
| `docker/compose-cluster.yml` | 3브로커 + Schema Registry + UI (19092–19094 / 18081 / 19080) |
| `buildSrc` | 챕터/라이브러리 convention |

## 챕터별 싱글 / 클러스터

모듈 `build.gradle.kts`:

```kotlin
import xyz.mon0mon.gradle.KafkaCluster

chapter {
    kafkaCluster.set(KafkaCluster.SINGLE)
    // kafkaCluster.set(KafkaCluster.CLUSTER)
}
```

기본값은 `SINGLE`입니다. 복제·ISR이 필요한 챕터만 `CLUSTER`로 바꿉니다.

| | SINGLE | CLUSTER |
|---|--------|---------|
| 기동 | `composeUp` | `clusterComposeUp` |
| bootstrap | `localhost:9092` | `localhost:19092,19093,19094` |
| Schema Registry | http://localhost:8081 | http://localhost:18081 |
| UI | http://localhost:9080 | http://localhost:19080 |

`run`이 선택한 Compose를 올리고 `-Dkafka.bootstrap.servers`, `-Dkafka.schema.registry.url`을 넣습니다. 예제는 `KafkaSettings.bootstrapServers()`와 `KafkaSettings.schemaRegistryUrl()`로 그 값을 읽습니다.

## 9.3 Kafka Connect

모듈 `:ch09-connect`입니다. `composeUp`이 브로커와 Connect를 함께 올리고, 아래 태스크가 책의 curl을 실행합니다.

| 태스크 | 책 | 하는 일 |
|--------|----|---------|
| `:ch09-connect:s932FileSourceSink` | 9.3.1, 9.3.2 | 워커 REST를 확인하고, `server.properties`를 토픽에 넣은 뒤 파일로 다시 씁니다. |
| `:ch09-connect:s933MysqlToElasticsearch` | 9.3.3 | MySQL `login`을 Kafka로 읽고 Elasticsearch `mysql.login`에 넣습니다. MySQL과 Elasticsearch는 별도 Compose입니다. |
| `:ch09-connect:s933Down` | 9.3.3 정리 | 그 MySQL과 Elasticsearch만 내립니다. |

9.3.4 개별 메시지 변환은 아직 없습니다. Connect REST는 http://localhost:8083 입니다.

```bat
gradlew.bat :ch09-connect:s932FileSourceSink
gradlew.bat :ch09-connect:s933MysqlToElasticsearch
gradlew.bat :ch09-connect:s933Down
```

## 새 챕터

1. `settings.gradle.kts`에 `include("ch04-consumer")`
2. 모듈에 `chapter.conventions` 적용 (`docs/configuration.md`의 템플릿)
3. `./gradlew :ch04-consumer:run`

## IntelliJ

Gradle 패널에서 `:ch03-producer` → `application` → `run`을 씁니다. `main`을 직접 Run하면 Kafka가 자동으로 안 뜹니다.
