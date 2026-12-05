package az.cbar.flinklab.model;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;

/** A savepoint of a Flink job, e.g. s3://flink-lab/savepoints/savepoint-4a1b2c-0123456789ab. */
@Entity
@Table(name = "flink_savepoint")
public class FlinkSavepoint {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "job_name")
    private String jobName;

    @Column(name = "flink_job_id")
    private String flinkJobId;

    private String location;

    @Column(name = "created_at")
    private Instant createdAt;

    protected FlinkSavepoint() {
    }

    public FlinkSavepoint(String jobName, String flinkJobId, String location) {
        this.jobName = jobName;
        this.flinkJobId = flinkJobId;
        this.location = location;
        this.createdAt = Instant.now();
    }

    public Long getId() {
        return id;
    }

    public String getJobName() {
        return jobName;
    }

    public String getFlinkJobId() {
        return flinkJobId;
    }

    public String getLocation() {
        return location;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }
}
