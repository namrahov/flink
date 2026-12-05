package az.cbar.flink.config;

/** Root of application.yml. */
public record JobConfig(
        KafkaConfig kafka,
        PaymentAggregationConfig paymentAggregation,
        OrderHistoryConfig orderHistory
) {
}
