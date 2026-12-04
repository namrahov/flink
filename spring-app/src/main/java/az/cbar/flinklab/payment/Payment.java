package az.cbar.flinklab.payment;

import java.math.BigDecimal;

/** Message on the "payments" topic. Field names must match PaymentEvent in flink-job. */
public record Payment(
        String id,
        String fromAccount,
        String toAccount,
        BigDecimal amount,
        String currency,
        long timestamp
) {
}
