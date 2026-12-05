package az.cbar.flink.job;

import az.cbar.flink.config.ConfigLoader;
import az.cbar.flink.config.JobConfig;
import az.cbar.flink.config.KafkaConfig;
import az.cbar.flink.config.PaymentAggregationConfig;
import az.cbar.flink.function.PaymentStatsAggregator;
import az.cbar.flink.function.SimulatedWorkFunction;
import az.cbar.flink.function.ToAccountAggregateFunction;
import az.cbar.flink.kafka.KafkaConnectorFactory;
import az.cbar.flink.model.AccountWindowAggregate;
import az.cbar.flink.model.PaymentEvent;
import az.cbar.flink.serialization.JsonSerializationSchema;
import az.cbar.flink.util.ArgsParser;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.util.OutputTag;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;

/**
 * payments (Kafka) -> event-time tumbling window per sender account -> count / sum / max
 * -> flag as suspicious when the window total reaches the threshold -> payment-aggregates (Kafka).
 *
 * <p>Event time: a payment belongs to the window of its own "timestamp", not of the moment Flink reads it.
 * <ul>
 *   <li><b>Watermark</b> = newest timestamp seen - max-out-of-orderness. A window fires once the watermark passes
 *       its end, so payments up to that much out of order are still counted on time.</li>
 *   <li><b>Allowed lateness</b>: a payment for an already fired window, but within this delay, updates the window
 *       and it fires again (lateUpdate = true).</li>
 *   <li><b>Too late</b>: anything later goes to a side output and is written to the late topic, never lost.</li>
 *   <li><b>Idleness</b>: a Kafka partition without messages stops holding the watermark back after a while.</li>
 * </ul>
 * Settings come from application.yml (kafka + payment-aggregation sections); optional --config &lt;file&gt;.
 */
public class PaymentAggregationJob {

    public static final String JOB_NAME = "payment-aggregation-job";

    private static final Logger LOG = LoggerFactory.getLogger(PaymentAggregationJob.class);

    /** Side output for payments that arrive after their window is final. Anonymous subclass keeps the type. */
    public static final OutputTag<PaymentEvent> TOO_LATE = new OutputTag<>("too-late-payments") {
    };

    public static void main(String[] args) throws Exception {
        JobConfig config = ConfigLoader.load(args);
        KafkaConfig kafka = config.kafka();
        PaymentAggregationConfig job = config.paymentAggregation();
        LOG.info("Starting {} with {} and {}", JOB_NAME, kafka, job);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(Duration.ofSeconds(job.checkpointIntervalSeconds()).toMillis());
        // Parallelism itself comes from the submit request (spring-app: app.flink.jobs[].parallelism).
        env.setMaxParallelism(job.maxParallelism());

        // uid(): a stable id per stateful operator. A savepoint stores state under these ids, so a new version of
        // the job finds its old state again. Never change a uid once the job runs in production.
        DataStream<PaymentEvent> payments = env.fromSource(
                        KafkaConnectorFactory.jsonSource(kafka, job.inputTopic(), job.groupId(), PaymentEvent.class),
                        eventTimeStrategy(job), "kafka-" + job.inputTopic())
                .uid("payments-source");

        // Load test only (--simulated-work-micros N): a slow step with N µs of CPU work per payment. It sits behind a
        // keyBy, i.e. in its own task after a network exchange, like a slow enrichment step or sink: when it cannot
        // keep up, the source in front of it becomes back-pressured (Flink UI -> job -> source -> BackPressure).
        long workMicros = Long.parseLong(ArgsParser.parse(args).getOrDefault("simulated-work-micros", "0"));
        if (workMicros > 0) {
            LOG.info("Load test: {} µs of CPU work per payment", workMicros);
            payments = payments
                    .keyBy(PaymentEvent::fromAccount)
                    .map(new SimulatedWorkFunction(workMicros))
                    .name("simulated-work")
                    .uid("simulated-work");
        }

        SingleOutputStreamOperator<AccountWindowAggregate> aggregates = aggregate(payments, job);

        aggregates
                .sinkTo(KafkaConnectorFactory.sink(kafka,
                        new JsonSerializationSchema<AccountWindowAggregate>(job.outputTopic(), AccountWindowAggregate::account),
                        JOB_NAME + "-aggregates"))
                .name("kafka-" + job.outputTopic())
                .uid("aggregates-sink");

        aggregates.getSideOutput(TOO_LATE)
                .sinkTo(KafkaConnectorFactory.sink(kafka,
                        new JsonSerializationSchema<PaymentEvent>(job.lateTopic(), PaymentEvent::fromAccount),
                        JOB_NAME + "-late"))
                .name("kafka-" + job.lateTopic())
                .uid("late-payments-sink");

        env.execute(JOB_NAME);
    }

    /** Event time = the payment's "timestamp"; watermark trails the newest one by max-out-of-orderness. */
    public static WatermarkStrategy<PaymentEvent> eventTimeStrategy(PaymentAggregationConfig job) {
        return WatermarkStrategy
                .<PaymentEvent>forBoundedOutOfOrderness(Duration.ofSeconds(job.maxOutOfOrdernessSeconds()))
                .withTimestampAssigner((payment, kafkaTimestamp) -> payment.timestamp())
                .withIdleness(Duration.ofSeconds(job.idleTimeoutSeconds()));
    }

    /**
     * The windowing logic, separate from Kafka so a test can feed it payments with chosen timestamps.
     * Too-late payments are available via {@code result.getSideOutput(TOO_LATE)}.
     */
    public static SingleOutputStreamOperator<AccountWindowAggregate> aggregate(DataStream<PaymentEvent> payments,
                                                                              PaymentAggregationConfig job) {
        return payments
                .filter(payment -> payment.fromAccount() != null && payment.amount() != null)
                .name("valid-payments")
                .uid("valid-payments")
                .keyBy(PaymentEvent::fromAccount)
                .window(TumblingEventTimeWindows.of(Duration.ofSeconds(job.windowSeconds())))
                .allowedLateness(Duration.ofSeconds(job.allowedLatenessSeconds()))
                .sideOutputLateData(TOO_LATE)
                .aggregate(new PaymentStatsAggregator(), new ToAccountAggregateFunction(job.alertThreshold()))
                .name("window-aggregate")
                .uid("payment-window");
    }
}
