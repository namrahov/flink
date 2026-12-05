package az.cbar.flinklab.model;

/**
 * Back pressure of one task (vertex) of a running Flink job, worst subtask.
 *
 * @param level             ok / low / high
 * @param backPressuredRatio share of time the task waited because the next task could not take more data
 * @param busyRatio          share of time the task was processing
 * @param idleRatio          share of time the task had nothing to do
 */
public record VertexBackpressure(String job, String vertex, int parallelism, String level,
                                 double backPressuredRatio, double busyRatio, double idleRatio) {
}
