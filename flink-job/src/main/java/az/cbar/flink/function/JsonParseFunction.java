package az.cbar.flink.function;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.typeutils.ResultTypeQueryable;
import org.apache.flink.util.Collector;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Parses JSON strings into {@code type}; bad messages are logged and skipped instead of failing the job.
 * ResultTypeQueryable tells Flink the output type, which generics alone would hide (type erasure).
 */
public class JsonParseFunction<T> extends RichFlatMapFunction<String, T> implements ResultTypeQueryable<T> {

    private static final Logger LOG = LoggerFactory.getLogger(JsonParseFunction.class);

    private final Class<T> type;
    private transient ObjectMapper mapper;

    public JsonParseFunction(Class<T> type) {
        this.type = type;
    }

    @Override
    public void open(OpenContext openContext) {
        mapper = new ObjectMapper().configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
    }

    @Override
    public void flatMap(String value, Collector<T> out) {
        try {
            out.collect(mapper.readValue(value, type));
        } catch (Exception e) {
            LOG.warn("Skipping invalid {} message: {}", type.getSimpleName(), value, e);
        }
    }

    @Override
    public TypeInformation<T> getProducedType() {
        return TypeInformation.of(type);
    }
}
