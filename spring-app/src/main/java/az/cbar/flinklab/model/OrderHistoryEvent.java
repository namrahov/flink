package az.cbar.flinklab.model;

/** Message on the "order-history" topic: one order joined with its user by Flink (OrderHistory in flink-job). */
public record OrderHistoryEvent(OrderEvent order, UserEvent user) {
}
