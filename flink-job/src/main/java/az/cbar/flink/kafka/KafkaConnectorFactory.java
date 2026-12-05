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

    public static <T> KafkaSink<T> sink(KafkaConfig kafka, KafkaRecordSerializationSchema<T> serializer) {
        return KafkaSink.<T>builder()
                .setKafkaProducerConfig(kafka.toClientProperties())
                .setBootstrapServers(kafka.bootstrapServers())
                .setRecordSerializer(serializer)
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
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
                .setValueOnlyDeserializer(deserializer)
                .build();
    }
}
