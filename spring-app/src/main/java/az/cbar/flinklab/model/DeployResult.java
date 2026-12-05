package az.cbar.flinklab.model;

/** Outcome of deploying one Flink job: action is "started" or "already-running". */
public record DeployResult(String name, String action, String jobId) {
}
