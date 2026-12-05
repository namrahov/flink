package az.cbar.flink.config;

/**
 * "order-history" section of application.yml.
 *
 * @param orderTtlDays how long an order stays in the join state after its last change (State TTL)
 */
public record OrderHistoryConfig(
        String usersTopic,
        String ordersTopic,
        String groupId,
        String collection,
        long orderTtlDays,
        long checkpointIntervalSeconds
) {
}
