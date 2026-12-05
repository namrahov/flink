package az.cbar.flinklab.model;

import java.util.List;

/**
 * @param state      Flink job state when the response was sent (FINISHED, FAILED, or RUNNING if still busy)
 * @param stdoutUrls Flink UI pages where the "(word,count)" lines printed by the job can be read
 */
public record WordCountJobResult(String fileName, String jobId, String state, List<String> stdoutUrls) {
}
