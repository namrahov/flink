package az.cbar.flinklab.model;

/** Outcome of deploying the Flink job: action is "started" or "already-running". */
public record DeployResult(String action, String jobId) {
}
