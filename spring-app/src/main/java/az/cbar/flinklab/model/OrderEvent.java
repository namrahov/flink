package az.cbar.flinklab.model;

import java.math.BigDecimal;

/**
 * Message on the "orders" topic (key = userId, so a user's orders stay in order on one partition).
 * Field names must match OrderEvent in flink-job.
 */
public record OrderEvent(Long id, Long userId, String product, int quantity, BigDecimal amount, String currency,
                         String status, String createdAt, String updatedAt) {

    public static OrderEvent from(Order order) {
        return new OrderEvent(order.getId(), order.getUserId(), order.getProduct(), order.getQuantity(),
                order.getAmount(), order.getCurrency(), order.getStatus(),
                String.valueOf(order.getCreatedAt()), String.valueOf(order.getUpdatedAt()));
    }
}
