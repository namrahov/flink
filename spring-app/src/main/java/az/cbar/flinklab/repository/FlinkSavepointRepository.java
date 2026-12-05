package az.cbar.flinklab.repository;

import az.cbar.flinklab.model.FlinkSavepoint;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.Optional;

public interface FlinkSavepointRepository extends JpaRepository<FlinkSavepoint, Long> {

    Optional<FlinkSavepoint> findFirstByJobNameOrderByCreatedAtDesc(String jobName);

    /** Newest first; used to delete savepoints beyond the retention count. */
    List<FlinkSavepoint> findByJobNameOrderByCreatedAtDesc(String jobName);
}
