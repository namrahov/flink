package az.cbar.flinklab.model;

/** Rows sent to Kafka by one sync run. */
public record SyncResult(int users, int orders, long durationMs) {
}
