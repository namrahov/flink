package az.cbar.flinklab.model;

import java.math.BigDecimal;

/**
 * Message on the "payment-aggregates" topic, produced by the Flink job (AccountWindowAggregate).
 *
 * @param lateUpdate true when a late payment changed an already published window; the newest result per
 *                   (account, windowStart) is the correct one
 */
public record AccountAggregate(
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
