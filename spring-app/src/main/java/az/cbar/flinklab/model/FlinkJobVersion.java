package az.cbar.flinklab.model;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;

/** The flink-job.jar build (SHA-256) a long-running job was last started with, and its Flink job id. */
@Entity
@Table(name = "flink_job_version")
public class FlinkJobVersion {

    @Id
    @Column(name = "job_name")
    private String jobName;

    @Column(name = "jar_sha256")
    private String jarSha256;

    @Column(name = "flink_job_id")
    private String flinkJobId;

    @Column(name = "deployed_at")
    private Instant deployedAt;

    protected FlinkJobVersion() {
    }

    public FlinkJobVersion(String jobName, String jarSha256, String flinkJobId) {
        this.jobName = jobName;
        this.jarSha256 = jarSha256;
        this.flinkJobId = flinkJobId;
        this.deployedAt = Instant.now();
    }

    public String getJobName() {
        return jobName;
    }

    public String getJarSha256() {
        return jarSha256;
    }

    public String getFlinkJobId() {
        return flinkJobId;
    }

    public Instant getDeployedAt() {
        return deployedAt;
    }
}
