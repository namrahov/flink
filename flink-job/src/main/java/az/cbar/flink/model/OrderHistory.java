package az.cbar.flink.model;

/**
 * One order joined with its user: a message of the "order-history" topic (key = order id).
 * JSON: {"order": {...}, "user": {...}}; spring-app turns it into a MongoDB document.
 */
public record OrderHistory(OrderEvent order, UserEvent user) {
}
