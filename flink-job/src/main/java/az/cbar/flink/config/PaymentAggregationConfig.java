package az.cbar.flink.config;

import java.math.BigDecimal;

/**
 * "payment-aggregation" section of application.yml.
 *
 * @param maxParallelism number of key groups the keyed state is split into; the upper limit for rescaling
 */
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
        long checkpointIntervalSeconds,
        int maxParallelism
) {
}
