package az.cbar.flink.serialization;

import az.cbar.flink.model.AccountWindowAggregate;

import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.kafka.clients.producer.ProducerRecord;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;

/** Writes each aggregate as JSON, keyed by account so one account always lands in the same partition. */
public class AccountAggregateSerializationSchema implements KafkaRecordSerializationSchema<AccountWindowAggregate> {

    private final String topic;
    private transient ObjectMapper mapper;

    public AccountAggregateSerializationSchema(String topic) {
        this.topic = topic;
    }

    @Override
    public void open(SerializationSchema.InitializationContext context, KafkaSinkContext sinkContext) {
        mapper = new ObjectMapper();
    }

    @Override
    public ProducerRecord<byte[], byte[]> serialize(AccountWindowAggregate element, KafkaSinkContext context,
                                                    Long timestamp) {
        try {
            return new ProducerRecord<>(
                    topic,
                    element.account().getBytes(StandardCharsets.UTF_8),
                    mapper.writeValueAsBytes(element));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot serialize " + element, e);
        }
    }
}
