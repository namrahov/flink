package az.cbar.flink.config;

import java.math.BigDecimal;

/** "payment-aggregation" section of application.yml. */
public record PaymentAggregationConfig(
        String inputTopic,
        String outputTopic,
        String groupId,
        long windowSeconds,
        BigDecimal alertThreshold,
        long checkpointIntervalSeconds
) {
}
