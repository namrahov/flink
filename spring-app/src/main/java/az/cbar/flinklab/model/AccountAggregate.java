package az.cbar.flinklab.model;

import java.math.BigDecimal;

/** Message on the "payment-aggregates" topic, produced by the Flink job (AccountWindowAggregate). */
public record AccountAggregate(
        String account,
        long paymentCount,
        BigDecimal totalAmount,
        BigDecimal maxAmount,
        long windowStart,
        long windowEnd,
        boolean suspicious
) {
}
