package az.cbar.flink.model;

import java.math.BigDecimal;

/** Message on the "orders" topic, published by spring-app from the PostgreSQL "orders" table. */
public record OrderEvent(Long id, Long userId, String product, int quantity, BigDecimal amount, String currency,
                         String status, String createdAt, String updatedAt) {
}
