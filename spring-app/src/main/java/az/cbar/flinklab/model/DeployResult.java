package az.cbar.flinklab.model;

/**
 * What the automatic reconcile did with one Flink job.
 *
 * @param action       "started" (empty state), "restored" (from checkpoint/savepoint) or "upgraded" (new jar)
 * @param restoredFrom checkpoint or savepoint the job was started from, or null
 */
public record DeployResult(String name, String action, String jobId, String restoredFrom) {
}
