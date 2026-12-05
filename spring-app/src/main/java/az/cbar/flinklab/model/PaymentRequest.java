package az.cbar.flinklab.model;

import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.PositiveOrZero;

import java.math.BigDecimal;

/**
 * @param secondsAgo optional: the payment happened this many seconds ago. Its event time ("timestamp") is moved
 *                   back, which simulates a payment that reaches Kafka late (e.g. from an offline terminal).
 */
public record PaymentRequest(
        @NotBlank String fromAccount,
        @NotBlank String toAccount,
        @NotNull @DecimalMin(value = "0.01") BigDecimal amount,
        @Pattern(regexp = "[A-Z]{3}") String currency,
        @PositiveOrZero @Max(86_400) Integer secondsAgo
) {
}
