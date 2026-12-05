package az.cbar.flink.model;

/**
 * One order joined with its user: a document of the MongoDB "order_history" collection (_id = order id).
 */
public record OrderHistory(OrderEvent order, UserEvent user) {
}
