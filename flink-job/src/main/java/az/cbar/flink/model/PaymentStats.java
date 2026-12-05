package az.cbar.flink.model;

import java.math.BigDecimal;

/**
 * Running count / total / max of one account inside one window (the window accumulator).
 * Public fields + no-arg constructor so Flink treats it as a POJO.
 */
public class PaymentStats {

    public long count;
    public BigDecimal total = BigDecimal.ZERO;
    public BigDecimal max = BigDecimal.ZERO;

    public PaymentStats() {
    }
}
