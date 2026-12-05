package az.cbar.flink.serialization;

import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.kafka.clients.producer.ProducerRecord;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.function.Function;

/** Writes any record to a Kafka topic as JSON, with the key taken from the record by {@code keyOf}. */
public class JsonSerializationSchema<T> implements KafkaRecordSerializationSchema<T> {

    /** Serializable key extractor (lambdas are shipped to the TaskManagers). */
    public interface KeyExtractor<T> extends Function<T, String>, Serializable {
    }

    private final String topic;
    private final KeyExtractor<T> keyOf;
    private transient ObjectMapper mapper;

    public JsonSerializationSchema(String topic, KeyExtractor<T> keyOf) {
        this.topic = topic;
        this.keyOf = keyOf;
    }

    @Override
    public void open(SerializationSchema.InitializationContext context, KafkaSinkContext sinkContext) {
        mapper = new ObjectMapper();
    }

    @Override
    public ProducerRecord<byte[], byte[]> serialize(T element, KafkaSinkContext context, Long timestamp) {
        try {
            return new ProducerRecord<>(topic, keyOf.apply(element).getBytes(StandardCharsets.UTF_8),
                    mapper.writeValueAsBytes(element));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot serialize " + element, e);
        }
    }
}
