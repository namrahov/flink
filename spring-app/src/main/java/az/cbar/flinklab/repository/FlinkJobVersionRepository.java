package az.cbar.flinklab.repository;

import az.cbar.flinklab.model.FlinkJobVersion;
import org.springframework.data.jpa.repository.JpaRepository;

public interface FlinkJobVersionRepository extends JpaRepository<FlinkJobVersion, String> {
}
