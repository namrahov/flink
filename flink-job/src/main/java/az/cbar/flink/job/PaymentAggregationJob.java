package az.cbar.flink.job;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

/**
 * payments (Kafka) -> parse JSON -> keyBy sender account -> tumbling window -> count / sum / max
 * -> flag as suspicious when the window total reaches the threshold -> payment-aggregates (Kafka).
 *
 * <p>Arguments (all optional): --bootstrap-servers kafka:29092 --input-topic payments
 * --output-topic payment-aggregates --group-id flink-payment-aggregator --window-seconds 10
 * --alert-threshold 50000
 */
public class PaymentAggregationJob {

    public static final String JOB_NAME = "payment-aggregation-job";

    public static void main(String[] args) throws Exception {
        Map<String, String> params = parseArgs(args);
        String bootstrapServers = params.getOrDefault("bootstrap-servers", "kafka:29092");
        String inputTopic = params.getOrDefault("input-topic", "payments");
        String outputTopic = params.getOrDefault("output-topic", "payment-aggregates");
        String groupId = params.getOrDefault("group-id", "flink-payment-aggregator");
        long windowSeconds = Long.parseLong(params.getOrDefault("window-seconds", "10"));
        BigDecimal alertThreshold = new BigDecimal(params.getOrDefault("alert-threshold", "50000"));

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(Duration.ofSeconds(10).toMillis());

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(bootstrapServers)
                .setTopics(inputTopic)
                .setGroupId(groupId)
                .setStartingOffsets(OffsetsInitializer.committedOffsets(
                        org.apache.kafka.clients.consumer.OffsetResetStrategy.EARLIEST))
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        KafkaSink<AccountWindowAggregate> sink = KafkaSink.<AccountWindowAggregate>builder()
                .setBootstrapServers(bootstrapServers)
                .setRecordSerializer(new AggregateSerializationSchema(outputTopic))
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();

        DataStream<PaymentEvent> payments = env
                .fromSource(source, WatermarkStrategy.noWatermarks(), "kafka-" + inputTopic)
                .flatMap(new JsonToPayment())
                .name("parse-json");

        payments
                .keyBy(PaymentEvent::fromAccount)
                .window(TumblingProcessingTimeWindows.of(Duration.ofSeconds(windowSeconds)))
                .aggregate(new SumCountMax(), new ToAggregate(alertThreshold))
                .name("window-aggregate")
                .sinkTo(sink)
                .name("kafka-" + outputTopic);

        env.execute(JOB_NAME);
    }

    /** "--key value" pairs; shared with WordCountJob. */
    static Map<String, String> parseArgs(String[] args) {
        Map<String, String> result = new HashMap<>();
        for (int i = 0; i + 1 < args.length; i += 2) {
            result.put(args[i].replaceFirst("^--", ""), args[i + 1]);
        }
        return result;
    }

    /** Parses JSON; bad messages are logged and skipped instead of failing the job. */
    static class JsonToPayment extends RichFlatMapFunction<String, PaymentEvent> {
        private static final Logger LOG = LoggerFactory.getLogger(JsonToPayment.class);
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

    /** Mutable accumulator: public fields + no-arg constructor so Flink treats it as a POJO. */
    public static class Acc {
        public long count;
        public BigDecimal total = BigDecimal.ZERO;
        public BigDecimal max = BigDecimal.ZERO;

        public Acc() {
        }
    }

    static class SumCountMax implements AggregateFunction<PaymentEvent, Acc, Acc> {
        @Override
        public Acc createAccumulator() {
            return new Acc();
        }

        @Override
        public Acc add(PaymentEvent event, Acc acc) {
            acc.count++;
            acc.total = acc.total.add(event.amount());
            acc.max = acc.max.max(event.amount());
            return acc;
        }

        @Override
        public Acc getResult(Acc acc) {
            return acc;
        }

        @Override
        public Acc merge(Acc a, Acc b) {
            a.count += b.count;
            a.total = a.total.add(b.total);
            a.max = a.max.max(b.max);
            return a;
        }
    }

    static class ToAggregate extends ProcessWindowFunction<Acc, AccountWindowAggregate, String, TimeWindow> {
        private final BigDecimal alertThreshold;

        ToAggregate(BigDecimal alertThreshold) {
            this.alertThreshold = alertThreshold;
        }

        @Override
        public void process(String account, Context context, Iterable<Acc> elements,
                            Collector<AccountWindowAggregate> out) {
            Acc acc = elements.iterator().next();
            out.collect(new AccountWindowAggregate(
                    account,
                    acc.count,
                    acc.total,
                    acc.max,
                    context.window().getStart(),
                    context.window().getEnd(),
                    acc.total.compareTo(alertThreshold) >= 0));
        }
    }
}
