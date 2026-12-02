// 9장 데이터 파이프라인. Kotlin 예제가 없어서 chapter.conventions 를 쓰지 않는다.
// 책의 curl 흐름은 scripts/ 에 있고, 이 태스크가 그 스크립트를 실행한다.

val windowsHost = System.getProperty("os.name").contains("Windows", ignoreCase = true)

fun registerBookScript(taskName: String, script: String, needsConnect: Boolean, summary: String) {
    tasks.register<Exec>(taskName) {
        group = "chapter 9"
        description = summary
        if (needsConnect) {
            dependsOn(rootProject.tasks.named("composeUp"))
        }
        val extension = if (windowsHost) "bat" else "sh"
        val scriptFile = layout.projectDirectory.file("scripts/$script.$extension").asFile
        if (windowsHost) {
            commandLine("cmd.exe", "/c", scriptFile.absolutePath)
        } else {
            commandLine("bash", scriptFile.absolutePath)
        }
    }
}

registerBookScript(
    taskName = "s932FileSourceSink",
    script = "s93-connect",
    needsConnect = true,
    summary = "책 9.3.1 카프카 커넥트 실행하기의 REST 확인과 9.3.2 파일 소스/파일 싱크. " +
        "composeUp 으로 브로커와 Connect(8083)를 올린 뒤 워커와 플러그인 목록을 조회한다. " +
        "FileStreamSource load-kafka-config 가 config/server.properties 를 토픽 kafka-config-topic 에 넣고, " +
        "FileStreamSink dump-kafka-config 가 그 토픽을 copy-of-server-properties 로 다시 쓴다. " +
        "싱크 커넥터는 책처럼 삭제하고, 소스 load-kafka-config 는 남겨 둔다.",
)

registerBookScript(
    taskName = "s933MysqlToElasticsearch",
    script = "s933-mysql-elasticsearch",
    needsConnect = true,
    summary = "책 9.3.3 커넥터 예제: MySQL에서 Elasticsearch로 데이터 보내기. " +
        "composeUp 으로 Connect 를 보장한 뒤, MySQL 과 Elasticsearch 는 kdg 와 별도인 " +
        "Compose 프로젝트 kdg-ch09-external 로 올린다. test.login 에 gwenshap, tpalino 를 넣고 " +
        "JDBC 소스 mysql-login-connector 가 토픽 mysql.login 을 만든다. 콘솔 컨슈머로 한 건을 확인한 다음 " +
        "Elasticsearch 싱크 elastic-login-connector 가 인덱스 mysql.login 에 적재한다. " +
        "이어서 nnarkede 행을 넣고 검색으로 확인한다. 9.3.4 개별 메시지 변환은 포함하지 않는다.",
)

registerBookScript(
    taskName = "s933Down",
    script = "s933-down",
    needsConnect = false,
    summary = "책 9.3.3 에서 띄운 MySQL 과 Elasticsearch 만 내린다. " +
        "kdg 브로커와 Connect 는 멈추지 않고, 데이터 볼륨도 지우지 않는다.",
)
