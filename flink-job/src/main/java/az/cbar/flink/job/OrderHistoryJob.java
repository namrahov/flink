package az.cbar.flink.job;

import az.cbar.flink.config.ConfigLoader;
import az.cbar.flink.config.JobConfig;
import az.cbar.flink.config.KafkaConfig;
import az.cbar.flink.config.OrderHistoryConfig;
import az.cbar.flink.function.JsonParseFunction;
import az.cbar.flink.function.UserOrderJoinFunction;
import az.cbar.flink.kafka.KafkaConnectorFactory;
import az.cbar.flink.model.OrderEvent;
import az.cbar.flink.model.OrderHistory;
import az.cbar.flink.model.UserEvent;
import az.cbar.flink.serialization.JsonSerializationSchema;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;

/**
 * users (Kafka) + orders (Kafka) -> join on user id -> one message per order with its user
 * -> "order-history" (Kafka, exactly-once).
 *
 * <p>spring-app fills the two input topics from PostgreSQL and consumes "order-history" into MongoDB: the database
 * belongs to the service, Flink only computes. Settings come from application.yml (kafka and order-history
 * sections); optional --config &lt;file&gt;.
 */
public class OrderHistoryJob {

    public static final String JOB_NAME = "order-history-job";

    private static final Logger LOG = LoggerFactory.getLogger(OrderHistoryJob.class);

    public static void main(String[] args) throws Exception {
        JobConfig config = ConfigLoader.load(args);
        KafkaConfig kafka = config.kafka();
        OrderHistoryConfig job = config.orderHistory();
        LOG.info("Starting {} with {} and {}", JOB_NAME, kafka, job);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(Duration.ofSeconds(job.checkpointIntervalSeconds()).toMillis());
        // Parallelism itself comes from the submit request (spring-app: app.flink.jobs[].parallelism).
        env.setMaxParallelism(job.maxParallelism());

        // uid(): stable operator ids, so the users/orders kept in the join state survive an upgrade via savepoint.
        DataStream<UserEvent> users = env
                .fromSource(KafkaConnectorFactory.stringSource(kafka, job.usersTopic(), job.groupId()),
                        WatermarkStrategy.noWatermarks(), "kafka-" + job.usersTopic())
                .uid("users-source")
                .flatMap(new JsonParseFunction<>(UserEvent.class))
                .name("parse-users")
                .uid("parse-users");

        DataStream<OrderEvent> orders = env
                .fromSource(KafkaConnectorFactory.stringSource(kafka, job.ordersTopic(), job.groupId()),
                        WatermarkStrategy.noWatermarks(), "kafka-" + job.ordersTopic())
                .uid("orders-source")
                .flatMap(new JsonParseFunction<>(OrderEvent.class))
                .name("parse-orders")
                .uid("parse-orders");

        users.connect(orders)
                .keyBy(UserEvent::id, OrderEvent::userId)   // orders.user_id = users.id
                .process(new UserOrderJoinFunction(Duration.ofDays(job.orderTtlDays())))
                .name("join-user-order")
                .uid("user-order-join")
                // Key = order id: every version of one order goes to the same partition, in order.
                .sinkTo(KafkaConnectorFactory.sink(kafka,
                        new JsonSerializationSchema<OrderHistory>(job.outputTopic(),
                                history -> String.valueOf(history.order().id())),
                        JOB_NAME + "-history"))
                .name("kafka-" + job.outputTopic())
                .uid("order-history-sink");

        env.execute(JOB_NAME);
    }
}
