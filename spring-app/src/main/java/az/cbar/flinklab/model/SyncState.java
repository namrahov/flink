package az.cbar.flinklab.model;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;

/** How far a table has been synced to Kafka: rows with updated_at after lastSyncedAt are sent next. */
@Entity
@Table(name = "sync_state")
public class SyncState {

    @Id
    @Column(name = "table_name")
    private String tableName;

    @Column(name = "last_synced_at")
    private Instant lastSyncedAt;

    protected SyncState() {
    }

    public SyncState(String tableName, Instant lastSyncedAt) {
        this.tableName = tableName;
        this.lastSyncedAt = lastSyncedAt;
    }

    public String getTableName() {
        return tableName;
    }

    public Instant getLastSyncedAt() {
        return lastSyncedAt;
    }
}
