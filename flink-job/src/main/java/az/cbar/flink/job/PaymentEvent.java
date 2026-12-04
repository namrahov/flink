package az.cbar.flink.job;

import java.math.BigDecimal;

/**
 * Payment as published by spring-app to the "payments" topic.
 */
public record PaymentEvent(
        String id,
        String fromAccount,
        String toAccount,
        BigDecimal amount,
        String currency,
        long timestamp
) {
}
