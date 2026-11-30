package xyz.mon0mon.ch08.s02_transaction.p05_use_transaction

import io.github.oshai.kotlinlogging.KotlinLogging
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.ConsumerRecords
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.errors.AuthorizationException
import org.apache.kafka.common.errors.OutOfOrderSequenceException
import org.apache.kafka.common.errors.ProducerFencedException
import xyz.mon0mon.common.KafkaSettings
import java.time.Duration
import java.util.Properties

private val logger = KotlinLogging.logger {}

/**
 * Book: §8.2.5 How to Use Transactions
 * Track: book
 * Client: kafka-clients 4.4.0
 *
 * Evolution:
 * - 0.11 `transactional.id`, `initTransactions`, `beginTransaction`, `commitTransaction`, `abortTransaction`.
 * - 2.5  `sendOffsetsToTransaction(offsets, consumer.groupMetadata())` (KIP-447). 책 2판의 직접 API.
 * - 2.x  이 절은 스트림즈 `exactly-once`를 먼저 권하고, 쓰지 않을 때 프로듀서 트랜잭션 API를 직접 호출한다.
 * - 4.0  `sendOffsetsToTransaction(offsets, groupId)` 삭제. Streams `exactly_once` 삭제 (`exactly_once_v2`).
 * - 4.4  치명 오류는 `ApplicationRecoverableException`, 트랜잭션만 버리는 오류는 `TransactionAbortableException`.
 *        책의 분기(펜스/순서/인가 vs `KafkaException`)는 그대로 둔다 → [CurrentUseTransactions].
 *
 * Still valid: `initTransactions`, `beginTransaction`, `commitTransaction`, `abortTransaction`, `groupMetadata()`
 *
 * 흐름:
 * 1. `transactional.id`로 프로듀서를 만들고 `initTransactions`로 이전 세션의 열린 트랜잭션을 정리한다.
 * 2. 한 트랜잭션에서 세 건을 보내고 `commitTransaction`한다.
 * 3. 다음 트랜잭션은 한 건을 보낸 뒤 `abortTransaction`한다. `read_committed` 컨슈머는 커밋된 세 건만 본다.
 * 4. 입력을 읽어 출력으로 바꾸고, 소비한 오프셋을 `sendOffsetsToTransaction`으로 같은 트랜잭션에 넣는다.
 * 5. 출력 토픽을 `read_committed`로 읽어 변환된 값만 남았는지 확인한다.
 */
object BookUseTransactions {
    private const val TXN_ID = "ch08-s025-book"
    private const val ATOMIC_TOPIC = "ch08-s025-book-atomic"
    private const val INPUT_TOPIC = "ch08-s025-book-input"
    private const val OUTPUT_TOPIC = "ch08-s025-book-output"
    private const val PROCESS_GROUP = "ch08-s025-book-process"
    private const val ATOMIC_VERIFY_GROUP = "ch08-s025-book-verify-atomic"
    private const val OUTPUT_VERIFY_GROUP = "ch08-s025-book-verify-output"
    private val INPUT_VALUES = listOf("alpha", "beta", "gamma")

    @JvmStatic
    fun main(args: Array<String>) {
        val runId = System.currentTimeMillis().toString()
        val committed = (0 until 3).map { "$runId-$it" }
        val aborted = "$runId-abort"

        val producer = KafkaProducer<String, String>(transactionalProducerProps())
        try {
            // region 8.2.5 트랜잭션 활용 법
            // 같은 transactional.id의 이전 인스턴스가 남긴 트랜잭션을 끝내고 epoch를 올린다. 한 프로듀서에서 한 번만 호출한다.
            producer.initTransactions()
            logger.info { "transactions initialized id=$TXN_ID" }

            try {
                producer.beginTransaction()
                // 4.4: 책 예제는 100건을 한 트랜잭션에 넣는다. 학습 실행은 3건만 보내고 커밋을 확인한다.
                for (value in committed) {
                    // 같은 키라 한 파티션에 순서대로 쌓인다. send 오류는 commit 때 KafkaException으로 올라온다.
                    producer.send(ProducerRecord(ATOMIC_TOPIC, runId, value))
                }
                producer.commitTransaction()
                logger.info { "committed topic=$ATOMIC_TOPIC values=$committed" }
            } catch (e: Exception) {
                onTransactionalError(producer, e)
            }

            try {
                producer.beginTransaction()
                producer.send(ProducerRecord(ATOMIC_TOPIC, runId, aborted))
                // send는 비동기다. flush로 파티션을 트랜잭션에 넣은 뒤에야 중단 마커가 그 레코드를 가린다.
                producer.flush()
                producer.abortTransaction()
                logger.info { "aborted topic=$ATOMIC_TOPIC value=$aborted" }
            } catch (e: Exception) {
                onTransactionalError(producer, e)
            }

            val atomicSeen = readCommitted(ATOMIC_TOPIC, ATOMIC_VERIFY_GROUP, runId)
            logCommitVisibility(atomicSeen, committed, aborted)

            seedInput(runId)
            KafkaConsumer<String, String>(processConsumerProps()).use { consumer ->
                consumer.subscribe(listOf(INPUT_TOPIC))
                consumeTransformProduce(producer, consumer, runId)
            }

            val outputSeen = readCommitted(OUTPUT_TOPIC, OUTPUT_VERIFY_GROUP, runId)
            val expectedOutput = INPUT_VALUES.map { "$runId-${it.uppercase()}" }
            logCommitVisibility(outputSeen, expectedOutput, abortedMarker = null)
            // endregion
        } finally {
            // 4.4: 책이 fatal 분기에서 close()를 호출한다. 여기서 한 번 닫으면 버퍼와 Sender 스레드가 끝난다.
            producer.close()
        }
    }

    private fun transactionalProducerProps(): Properties {
        val props = Properties()
        props[ProducerConfig.BOOTSTRAP_SERVERS_CONFIG] = KafkaSettings.bootstrapServers()
        props[ProducerConfig.CLIENT_ID_CONFIG] = "ch08-s025-book"
        // 4.4: 책의 "transactional.id" 문자열 키. transactional.id가 있으면 멱등 프로듀서가 켜지고, send는 트랜잭션 안에서만 한다.
        props[ProducerConfig.TRANSACTIONAL_ID_CONFIG] = TXN_ID
        props[ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG] =
            "org.apache.kafka.common.serialization.StringSerializer"
        props[ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG] =
            "org.apache.kafka.common.serialization.StringSerializer"
        return props
    }

    private fun processConsumerProps(): Properties {
        val props = Properties()
        props[ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG] = KafkaSettings.bootstrapServers()
        props[ConsumerConfig.GROUP_ID_CONFIG] = PROCESS_GROUP
        props[ConsumerConfig.CLIENT_ID_CONFIG] = "ch08-s025-book-process"
        props[ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG] =
            "org.apache.kafka.common.serialization.StringDeserializer"
        props[ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG] =
            "org.apache.kafka.common.serialization.StringDeserializer"
        // 오프셋은 컨슈머가 커밋하지 않는다. 프로듀서 트랜잭션이 성공할 때만 소비한 것으로 본다.
        props[ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG] = "false"
        props[ConsumerConfig.AUTO_OFFSET_RESET_CONFIG] = "earliest"
        // 8.2.3: read_committed는 커밋된 트랜잭션과 비트랜잭션 레코드만 반환한다.
        props[ConsumerConfig.ISOLATION_LEVEL_CONFIG] = "read_committed"
        return props
    }

    /**
     * 책: 펜스, 순서 역전, 인가 실패는 이 프로듀서를 닫고 끝낸다. 그 외 KafkaException은 트랜잭션을 중단하고 다시 시도한다.
     * 학습 실행은 재시도 루프 대신 예외를 다시 던져 실패를 드러낸다.
     */
    private fun onTransactionalError(producer: KafkaProducer<String, String>, error: Exception): Nothing {
        val fatal = error is ProducerFencedException ||
            error is OutOfOrderSequenceException ||
            error is AuthorizationException
        if (fatal) {
            logger.error(error) { "fatal transactional error" }
            throw error
        }
        logger.error(error) { "abort transaction" }
        try {
            producer.abortTransaction()
        } catch (abortError: Exception) {
            logger.error(abortError) { "abort failed" }
        }
        throw error
    }

    private fun seedInput(runId: String) {
        val props = Properties()
        props[ProducerConfig.BOOTSTRAP_SERVERS_CONFIG] = KafkaSettings.bootstrapServers()
        props[ProducerConfig.CLIENT_ID_CONFIG] = "ch08-s025-book-seed"
        props[ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG] =
            "org.apache.kafka.common.serialization.StringSerializer"
        props[ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG] =
            "org.apache.kafka.common.serialization.StringSerializer"
        KafkaProducer<String, String>(props).use { producer ->
            for (value in INPUT_VALUES) {
                val record = ProducerRecord(INPUT_TOPIC, runId, "$runId-$value")
                val metadata = producer.send(record).get()
                logger.info {
                    "seeded topic=${metadata.topic()} partition=${metadata.partition()} offset=${metadata.offset()} value=${record.value()}"
                }
            }
        }
    }

    private fun consumeTransformProduce(
        producer: KafkaProducer<String, String>,
        consumer: KafkaConsumer<String, String>,
        runId: String,
    ) {
        val expected = INPUT_VALUES.map { "$runId-$it" }.toSet()
        val seen = mutableSetOf<String>()
        val deadline = System.currentTimeMillis() + 20_000
        while (seen.size < expected.size && System.currentTimeMillis() < deadline) {
            val records = consumer.poll(Duration.ofMillis(200))
            if (records.isEmpty) {
                continue
            }
            try {
                producer.beginTransaction()
                for (record in records) {
                    val value = record.value()
                    if (value != null) {
                        producer.send(ProducerRecord(OUTPUT_TOPIC, record.key(), value.uppercase()))
                        if (value in expected) {
                            seen += value
                        }
                    }
                }
                // 4.4: 책 시절의 sendOffsetsToTransaction(offsets, groupId)는 4.0에서 삭제됐다. 세대 정보가 있는 groupMetadata를 넘긴다.
                producer.sendOffsetsToTransaction(nextOffsets(records), consumer.groupMetadata())
                producer.commitTransaction()
                logger.info { "consume-transform-produce committed seen=$seen" }
            } catch (e: Exception) {
                onTransactionalError(producer, e)
            }
        }
        if (seen.size < expected.size) {
            logger.error { "process timed out seen=$seen expected=$expected" }
        }
    }

    /** 커밋할 위치는 마지막으로 읽은 오프셋의 다음이다. */
    private fun nextOffsets(records: ConsumerRecords<String, String>): Map<TopicPartition, OffsetAndMetadata> {
        val offsets = linkedMapOf<TopicPartition, OffsetAndMetadata>()
        for (partition in records.partitions()) {
            val last: ConsumerRecord<String, String> = records.records(partition).last()
            offsets[partition] = OffsetAndMetadata(last.offset() + 1)
        }
        return offsets
    }

    private fun readCommitted(topic: String, group: String, runId: String): List<String> {
        val props = Properties()
        props[ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG] = KafkaSettings.bootstrapServers()
        props[ConsumerConfig.GROUP_ID_CONFIG] = "$group-$runId"
        props[ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG] =
            "org.apache.kafka.common.serialization.StringDeserializer"
        props[ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG] =
            "org.apache.kafka.common.serialization.StringDeserializer"
        props[ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG] = "false"
        props[ConsumerConfig.AUTO_OFFSET_RESET_CONFIG] = "earliest"
        props[ConsumerConfig.ISOLATION_LEVEL_CONFIG] = "read_committed"
        val found = mutableListOf<String>()
        KafkaConsumer<String, String>(props).use { consumer ->
            consumer.subscribe(listOf(topic))
            val deadline = System.currentTimeMillis() + 15_000
            var caughtUp = false
            while (!caughtUp && System.currentTimeMillis() < deadline) {
                val records = consumer.poll(Duration.ofMillis(200))
                if (records.isEmpty && found.isNotEmpty()) {
                    caughtUp = true
                }
                for (record in records) {
                    val value = record.value()
                    if (value != null && value.startsWith(runId)) {
                        found += value
                        logger.info {
                            "read_committed topic=${record.topic()} partition=${record.partition()} offset=${record.offset()} value=$value"
                        }
                    }
                }
            }
        }
        return found
    }

    private fun logCommitVisibility(seen: List<String>, committed: List<String>, abortedMarker: String?) {
        val missing = committed.filter { it !in seen }
        if (missing.isEmpty()) {
            logger.info { "read_committed saw committed=$committed" }
        } else {
            logger.error { "read_committed missing=$missing seen=$seen" }
        }
        if (abortedMarker != null && abortedMarker in seen) {
            logger.error { "read_committed saw aborted value=$abortedMarker" }
        } else if (abortedMarker != null) {
            logger.info { "read_committed skipped aborted value=$abortedMarker" }
        }
    }
}
