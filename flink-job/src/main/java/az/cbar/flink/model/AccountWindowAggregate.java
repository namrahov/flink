package az.cbar.flink.model;

import java.math.BigDecimal;

/**
 * Result of one tumbling window for one sender account, written to the "payment-aggregates" topic.
 */
public record AccountWindowAggregate(
        String account,
        long paymentCount,
        BigDecimal totalAmount,
        BigDecimal maxAmount,
        long windowStart,
        long windowEnd,
        boolean suspicious
) {
}
