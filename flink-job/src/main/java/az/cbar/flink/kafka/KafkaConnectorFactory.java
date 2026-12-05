package az.cbar.flink.kafka;

import az.cbar.flink.config.KafkaConfig;
import az.cbar.flink.serialization.SafeJsonDeserializationSchema;

import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;

import java.util.Properties;

/** The only place that knows how to connect to Kafka; jobs just ask for a source or a sink. */
public final class KafkaConnectorFactory {

    private KafkaConnectorFactory() {
    }

    /** Reads a topic as strings; resumes from the group's committed offsets, or from the beginning. */
    public static KafkaSource<String> stringSource(KafkaConfig kafka, String topic, String groupId) {
        return source(kafka, topic, groupId, new SimpleStringSchema());
    }

    /**
     * Reads a topic as JSON objects of {@code type}. Use this when the job needs event time: the source then knows
     * each record's timestamp and keeps a watermark per Kafka partition.
     */
    public static <T> KafkaSource<T> jsonSource(KafkaConfig kafka, String topic, String groupId, Class<T> type) {
        return source(kafka, topic, groupId, new SafeJsonDeserializationSchema<>(type));
    }

    /**
     * Exactly-once Kafka sink: records are written inside a Kafka transaction that is committed only when the
     * checkpoint completes. After a failure Flink restores the last checkpoint and the open transaction is aborted,
     * so no record is lost and none appears twice for consumers with isolation.level=read_committed.
     * Results therefore become visible once per checkpoint (every 10 s here).
     *
     * @param transactionalIdPrefix unique per sink across all jobs on the cluster (and stable across upgrades):
     *                              Kafka uses it to fence off the transactions of a crashed previous attempt
     */
    public static <T> KafkaSink<T> sink(KafkaConfig kafka, KafkaRecordSerializationSchema<T> serializer,
                                        String transactionalIdPrefix) {
        Properties producerConfig = kafka.toClientProperties();
        producerConfig.setProperty("transaction.timeout.ms", String.valueOf(kafka.transactionTimeoutMs()));
        return KafkaSink.<T>builder()
                .setKafkaProducerConfig(producerConfig)
                .setBootstrapServers(kafka.bootstrapServers())
                .setRecordSerializer(serializer)
                .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
                .setTransactionalIdPrefix(transactionalIdPrefix)
                .build();
    }

    private static <T> KafkaSource<T> source(KafkaConfig kafka, String topic, String groupId,
                                             DeserializationSchema<T> deserializer) {
        return KafkaSource.<T>builder()
                .setProperties(kafka.toClientProperties())
                .setBootstrapServers(kafka.bootstrapServers())
                .setTopics(topic)
                .setGroupId(groupId)
                .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
                // Partitions added to the topic later (scaling out) are picked up within 30 s, read from the start.
                .setProperty("partition.discovery.interval.ms", "30000")
                .setValueOnlyDeserializer(deserializer)
                .build();
    }
}
