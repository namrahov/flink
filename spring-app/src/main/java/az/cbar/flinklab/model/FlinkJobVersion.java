package az.cbar.flinklab.model;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;

/**
 * How a long-running job was last started: jar build (SHA-256), parallelism and program arguments, plus its Flink
 * job id. When the configured values differ, the job is restarted from a savepoint with the new ones.
 */
@Entity
@Table(name = "flink_job_version")
public class FlinkJobVersion {

    @Id
    @Column(name = "job_name")
    private String jobName;

    @Column(name = "jar_sha256")
    private String jarSha256;

    private Integer parallelism;

    @Column(name = "program_args")
    private String programArgs;

    @Column(name = "flink_job_id")
    private String flinkJobId;

    @Column(name = "deployed_at")
    private Instant deployedAt;

    protected FlinkJobVersion() {
    }

    public FlinkJobVersion(String jobName, String jarSha256, int parallelism, String programArgs, String flinkJobId) {
        this.jobName = jobName;
        this.jarSha256 = jarSha256;
        this.parallelism = parallelism;
        this.programArgs = programArgs;
        this.flinkJobId = flinkJobId;
        this.deployedAt = Instant.now();
    }

    public String getJobName() {
        return jobName;
    }

    public String getJarSha256() {
        return jarSha256;
    }

    public Integer getParallelism() {
        return parallelism;
    }

    public String getProgramArgs() {
        return programArgs;
    }

    public String getFlinkJobId() {
        return flinkJobId;
    }

    public Instant getDeployedAt() {
        return deployedAt;
    }
}
