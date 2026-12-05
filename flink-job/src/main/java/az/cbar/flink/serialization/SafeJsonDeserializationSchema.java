package az.cbar.flink.serialization;

import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;

/**
 * Turns Kafka message bytes into {@code type} inside the Kafka source. Parsing in the source (not in a later map)
 * lets the source read the event time of each record and track a watermark per Kafka partition.
 * Invalid JSON is logged and skipped (returning null drops the record) instead of failing the job.
 */
public class SafeJsonDeserializationSchema<T> implements DeserializationSchema<T> {

    private static final Logger LOG = LoggerFactory.getLogger(SafeJsonDeserializationSchema.class);

    private final Class<T> type;
    private transient ObjectMapper mapper;

    public SafeJsonDeserializationSchema(Class<T> type) {
        this.type = type;
    }

    @Override
    public void open(InitializationContext context) {
        mapper = new ObjectMapper().configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
    }

    @Override
    public T deserialize(byte[] message) {
        try {
            return mapper.readValue(message, type);
        } catch (Exception e) {
            LOG.warn("Skipping invalid {} message: {}", type.getSimpleName(),
                    new String(message, StandardCharsets.UTF_8), e);
            return null;
        }
    }

    @Override
    public boolean isEndOfStream(T nextElement) {
        return false;
    }

    @Override
    public TypeInformation<T> getProducedType() {
        return TypeInformation.of(type);
    }
}
