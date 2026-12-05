package az.cbar.flinklab.repository;

import az.cbar.flinklab.model.SyncState;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SyncStateRepository extends JpaRepository<SyncState, String> {
}
