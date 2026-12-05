package az.cbar.flink.function;

import az.cbar.flink.model.PaymentEvent;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.util.Collector;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Parses payment JSON; bad messages are logged and skipped instead of failing the job. */
public class JsonToPaymentFunction extends RichFlatMapFunction<String, PaymentEvent> {

    private static final Logger LOG = LoggerFactory.getLogger(JsonToPaymentFunction.class);

    private transient ObjectMapper mapper;

    @Override
    public void open(OpenContext openContext) {
        mapper = new ObjectMapper().configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
    }

    @Override
    public void flatMap(String value, Collector<PaymentEvent> out) {
        try {
            PaymentEvent event = mapper.readValue(value, PaymentEvent.class);
            if (event.fromAccount() != null && event.amount() != null) {
                out.collect(event);
            }
        } catch (Exception e) {
            LOG.warn("Skipping invalid payment message: {}", value, e);
        }
    }
}
