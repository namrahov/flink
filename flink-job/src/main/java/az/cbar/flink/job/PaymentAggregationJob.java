package az.cbar.flink.job;

import az.cbar.flink.config.ConfigLoader;
import az.cbar.flink.config.JobConfig;
import az.cbar.flink.config.KafkaConfig;
import az.cbar.flink.config.PaymentAggregationConfig;
import az.cbar.flink.function.JsonToPaymentFunction;
import az.cbar.flink.function.PaymentStatsAggregator;
import az.cbar.flink.function.ToAccountAggregateFunction;
import az.cbar.flink.kafka.KafkaConnectorFactory;
import az.cbar.flink.model.PaymentEvent;
import az.cbar.flink.serialization.AccountAggregateSerializationSchema;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;

/**
 * payments (Kafka) -> parse JSON -> keyBy sender account -> tumbling window -> count / sum / max
 * -> flag as suspicious when the window total reaches the threshold -> payment-aggregates (Kafka).
 *
 * <p>Settings come from application.yml (kafka + payment-aggregation sections); optional --config &lt;file&gt;.
 */
public class PaymentAggregationJob {

    public static final String JOB_NAME = "payment-aggregation-job";

    private static final Logger LOG = LoggerFactory.getLogger(PaymentAggregationJob.class);

    public static void main(String[] args) throws Exception {
        JobConfig config = ConfigLoader.load(args);
        KafkaConfig kafka = config.kafka();
        PaymentAggregationConfig job = config.paymentAggregation();
        LOG.info("Starting {} with {} and {}", JOB_NAME, kafka, job);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(Duration.ofSeconds(job.checkpointIntervalSeconds()).toMillis());

        env.fromSource(KafkaConnectorFactory.stringSource(kafka, job.inputTopic(), job.groupId()),
                        WatermarkStrategy.noWatermarks(), "kafka-" + job.inputTopic())
                .flatMap(new JsonToPaymentFunction())
                .name("parse-json")
                .keyBy(PaymentEvent::fromAccount)
                .window(TumblingProcessingTimeWindows.of(Duration.ofSeconds(job.windowSeconds())))
                .aggregate(new PaymentStatsAggregator(), new ToAccountAggregateFunction(job.alertThreshold()))
                .name("window-aggregate")
                .sinkTo(KafkaConnectorFactory.sink(kafka, new AccountAggregateSerializationSchema(job.outputTopic())))
                .name("kafka-" + job.outputTopic());

        env.execute(JOB_NAME);
    }
}
