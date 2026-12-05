package az.cbar.flink.config;

/**
 * "order-history" section of application.yml.
 *
 * @param outputTopic    Kafka topic for the joined result (one message per order with its user)
 * @param orderTtlDays   how long an order stays in the join state after its last change (State TTL)
 * @param maxParallelism number of key groups the keyed state is split into; the upper limit for rescaling
 */
public record OrderHistoryConfig(
        String usersTopic,
        String ordersTopic,
        String outputTopic,
        String groupId,
        long orderTtlDays,
        long checkpointIntervalSeconds,
        int maxParallelism
) {
}
