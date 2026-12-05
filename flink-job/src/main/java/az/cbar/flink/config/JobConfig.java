package az.cbar.flink.config;

/** Root of application.yml. */
public record JobConfig(
        KafkaConfig kafka,
        MongoConfig mongo,
        PaymentAggregationConfig paymentAggregation,
        OrderHistoryConfig orderHistory
) {
}
