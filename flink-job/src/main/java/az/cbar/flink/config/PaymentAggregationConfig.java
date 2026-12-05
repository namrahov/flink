package az.cbar.flink.config;

import java.math.BigDecimal;

/** "payment-aggregation" section of application.yml. */
public record PaymentAggregationConfig(
        String inputTopic,
        String outputTopic,
        String lateTopic,
        String groupId,
        long windowSeconds,
        long maxOutOfOrdernessSeconds,
        long allowedLatenessSeconds,
        long idleTimeoutSeconds,
        BigDecimal alertThreshold,
        long checkpointIntervalSeconds
) {
}
