package az.cbar.flink.model;

import java.math.BigDecimal;

/**
 * Result of one event-time window for one sender account, written to the "payment-aggregates" topic.
 *
 * @param lateUpdate false for the window's first result (fired when the watermark passed the window end);
 *                   true when a late payment (within allowed lateness) changed an already published window.
 *                   Consumers should keep the newest result per (account, windowStart).
 */
public record AccountWindowAggregate(
        String account,
        long paymentCount,
        BigDecimal totalAmount,
        BigDecimal maxAmount,
        long windowStart,
        long windowEnd,
        boolean suspicious,
        boolean lateUpdate
) {
}
