package az.cbar.flink.config;

/**
 * "order-history" section of application.yml.
 *
 * @param outputTopic  Kafka topic for the joined result (one message per order with its user)
 * @param orderTtlDays how long an order stays in the join state after its last change (State TTL)
 */
public record OrderHistoryConfig(
        String usersTopic,
        String ordersTopic,
        String outputTopic,
        String groupId,
        long orderTtlDays,
        long checkpointIntervalSeconds
) {
}
