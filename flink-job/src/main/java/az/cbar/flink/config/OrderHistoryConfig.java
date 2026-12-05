package az.cbar.flink.config;

/** "order-history" section of application.yml. */
public record OrderHistoryConfig(
        String usersTopic,
        String ordersTopic,
        String groupId,
        String collection,
        long checkpointIntervalSeconds
) {
}
