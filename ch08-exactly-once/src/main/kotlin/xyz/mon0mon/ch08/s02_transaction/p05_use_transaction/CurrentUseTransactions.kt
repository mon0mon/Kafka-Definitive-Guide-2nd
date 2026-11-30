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
import org.apache.kafka.common.IsolationLevel
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.errors.ApplicationRecoverableException
import org.apache.kafka.common.errors.TransactionAbortableException
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.common.serialization.StringSerializer
import xyz.mon0mon.common.KafkaSettings
import java.time.Duration

private val logger = KotlinLogging.logger {}

/**
 * Book: §8.2.5 How to Use Transactions
 * Track: current
 * Client: kafka-clients 4.4.0
 *
 * Evolution:
 * - 0.11 `transactional.id`, `initTransactions`, begin/commit/abort.
 * - 2.5  `sendOffsetsToTransaction(offsets, groupMetadata)` (KIP-447, [BookUseTransactions]).
 * - 3.0  `enable.idempotence` 기본 true. `transactional.id`가 있으면 멱등과 `acks=all`이 따라온다.
 *        Streams 보장은 `processing.guarantee=exactly_once_v2`.
 * - 4.0  그룹 id 문자열 오버로드 삭제. `TransactionAbortableException`은 중단 후 같은 프로듀서로 재시도하고,
 *        `ApplicationRecoverableException`은 프로듀서를 닫고 다시 만든다.
 *
 * Replaces: [BookUseTransactions]
 * Removed: `sendOffsetsToTransaction(Map, String)`, Streams `processing.guarantee=exactly_once`
 * Still valid: `initTransactions`, `beginTransaction`, `commitTransaction`, `abortTransaction`, `groupMetadata()`
 *
 * 흐름:
 * 1. `Map`과 시리얼라이저 인스턴스로 트랜잭션 프로듀서를 열고, `use`가 `close`를 담당한다.
 * 2. `initTransactions` 한 번 뒤, 세 건을 커밋하고 한 건은 중단한다.
 * 3. `read_committed` 컨슈머로 커밋된 값만 보이는지 확인한다.
 * 4. 입력을 변환해 출력으로 쓰고, 다음 오프셋과 리더 에포크를 `sendOffsetsToTransaction`에 넣는다.
 * 5. 출력 토픽에서 변환된 값만 읽힌다.
 */
object CurrentUseTransactions {
    private const val TXN_ID = "ch08-s025-current"
    private const val ATOMIC_TOPIC = "ch08-s025-current-atomic"
    private const val INPUT_TOPIC = "ch08-s025-current-input"
    private const val OUTPUT_TOPIC = "ch08-s025-current-output"
    private const val PROCESS_GROUP = "ch08-s025-current-process"
    private const val ATOMIC_VERIFY_GROUP = "ch08-s025-current-verify-atomic"
    private const val OUTPUT_VERIFY_GROUP = "ch08-s025-current-verify-output"
    private val INPUT_VALUES = listOf("alpha", "beta", "gamma")

    @JvmStatic
    fun main(args: Array<String>) {
        val runId = System.currentTimeMillis().toString()
        val committed = (0 until 3).map { "$runId-$it" }
        val aborted = "$runId-abort"

        KafkaProducer(producerConfigs(TXN_ID, "ch08-s025-current"), StringSerializer(), StringSerializer()).use { producer ->
            // region 8.2.5 트랜잭션 활용 법
            producer.initTransactions()
            logger.info { "transactions initialized id=$TXN_ID" }

            inTransaction(producer) {
                for (value in committed) {
                    producer.send(ProducerRecord(ATOMIC_TOPIC, runId, value))
                }
            }
            logger.info { "committed topic=$ATOMIC_TOPIC values=$committed" }

            inTransaction(producer, commit = false) {
                producer.send(ProducerRecord(ATOMIC_TOPIC, runId, aborted))
                producer.flush()
            }
            logger.info { "aborted topic=$ATOMIC_TOPIC value=$aborted" }

            val atomicSeen = readCommitted(ATOMIC_TOPIC, ATOMIC_VERIFY_GROUP, runId)
            logCommitVisibility(atomicSeen, committed, aborted)

            seedInput(runId)
            KafkaConsumer(processConsumerConfigs(), StringDeserializer(), StringDeserializer()).use { consumer ->
                consumer.subscribe(listOf(INPUT_TOPIC))
                consumeTransformProduce(producer, consumer, runId)
            }

            val outputSeen = readCommitted(OUTPUT_TOPIC, OUTPUT_VERIFY_GROUP, runId)
            logCommitVisibility(outputSeen, INPUT_VALUES.map { "$runId-${it.uppercase()}" }, abortedMarker = null)
            // endregion
        }
    }

    private fun producerConfigs(transactionalId: String?, clientId: String): Map<String, Any> {
        val configs = mutableMapOf<String, Any>(
            ProducerConfig.BOOTSTRAP_SERVERS_CONFIG to KafkaSettings.bootstrapServers(),
            ProducerConfig.CLIENT_ID_CONFIG to clientId,
        )
        if (transactionalId != null) {
            configs[ProducerConfig.TRANSACTIONAL_ID_CONFIG] = transactionalId
        }
        return configs
    }

    private fun processConsumerConfigs(): Map<String, Any> = mapOf(
        ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to KafkaSettings.bootstrapServers(),
        ConsumerConfig.GROUP_ID_CONFIG to PROCESS_GROUP,
        ConsumerConfig.CLIENT_ID_CONFIG to "ch08-s025-current-process",
        ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG to false,
        ConsumerConfig.AUTO_OFFSET_RESET_CONFIG to "earliest",
        ConsumerConfig.ISOLATION_LEVEL_CONFIG to IsolationLevel.READ_COMMITTED.toString(),
    )

    /**
     * `commit`이 false면 flush 뒤 abort한다. 파티션이 트랜잭션에 등록된 다음 중단 마커를 쓰기 위해서다.
     * abortable은 같은 프로듀서로 중단만 하고, recoverable은 프로듀서를 다시 만들어야 하므로 예외를 올린다.
     */
    private fun inTransaction(
        producer: KafkaProducer<String, String>,
        commit: Boolean = true,
        block: () -> Unit,
    ) {
        try {
            producer.beginTransaction()
            block()
            if (commit) {
                producer.commitTransaction()
            } else {
                producer.abortTransaction()
            }
        } catch (e: TransactionAbortableException) {
            logger.error(e) { "abortable transactional error" }
            producer.abortTransaction()
            throw e
        } catch (e: ApplicationRecoverableException) {
            logger.error(e) { "fatal transactional error; recreate the producer" }
            throw e
        }
    }

    private fun seedInput(runId: String) {
        KafkaProducer(
            producerConfigs(transactionalId = null, clientId = "ch08-s025-current-seed"),
            StringSerializer(),
            StringSerializer(),
        ).use { producer ->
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
            inTransaction(producer) {
                for (record in records) {
                    val value = record.value() ?: continue
                    producer.send(ProducerRecord(OUTPUT_TOPIC, record.key(), value.uppercase()))
                    if (value in expected) {
                        seen += value
                    }
                }
                producer.sendOffsetsToTransaction(nextOffsets(records), consumer.groupMetadata())
            }
            logger.info { "consume-transform-produce committed seen=$seen" }
        }
        if (seen.size < expected.size) {
            logger.error { "process timed out seen=$seen expected=$expected" }
        }
    }

    /** 다음 오프셋과 그 레코드의 리더 에포크를 같이 커밋한다. */
    private fun nextOffsets(records: ConsumerRecords<String, String>): Map<TopicPartition, OffsetAndMetadata> {
        val offsets = linkedMapOf<TopicPartition, OffsetAndMetadata>()
        for (partition in records.partitions()) {
            val last: ConsumerRecord<String, String> = records.records(partition).last()
            offsets[partition] = OffsetAndMetadata(last.offset() + 1, last.leaderEpoch(), "")
        }
        return offsets
    }

    private fun readCommitted(topic: String, group: String, runId: String): List<String> {
        val configs = mapOf(
            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to KafkaSettings.bootstrapServers(),
            ConsumerConfig.GROUP_ID_CONFIG to "$group-$runId",
            ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG to false,
            ConsumerConfig.AUTO_OFFSET_RESET_CONFIG to "earliest",
            ConsumerConfig.ISOLATION_LEVEL_CONFIG to IsolationLevel.READ_COMMITTED.toString(),
        )
        val found = mutableListOf<String>()
        KafkaConsumer(configs, StringDeserializer(), StringDeserializer()).use { consumer ->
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
