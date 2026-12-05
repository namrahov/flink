package az.cbar.flinklab.service;

import az.cbar.flinklab.config.AppProperties;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.core.io.FileSystemResource;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.util.MultiValueMap;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Thin client for the Flink REST API (the same API the Flink Web UI on :8081 uses).
 * https://nightlies.apache.org/flink/flink-docs-stable/docs/ops/rest_api/
 */
@Component
public class FlinkRestClient {

    private static final ParameterizedTypeReference<Map<String, Object>> JSON_MAP = new ParameterizedTypeReference<>() {
    };

    private final RestClient restClient;

    public FlinkRestClient(RestClient.Builder builder, AppProperties props) {
        this.restClient = builder.baseUrl(props.flink().restUrl()).build();
    }

    /** Cluster summary: task managers, slots, running jobs, Flink version. */
    public Map<String, Object> overview() {
        return restClient.get().uri("/overview").retrieve().body(JSON_MAP);
    }

    public List<Map<String, Object>> jobs() {
        return list("/jobs/overview", "jobs");
    }

    /** The job's vertices (tasks): id, name, parallelism. */
    public List<Map<String, Object>> vertices(String jobId) {
        return list("/jobs/" + jobId, "vertices");
    }

    /**
     * Back pressure of one vertex: backpressureLevel ok/low/high and, per subtask, the share of time it was
     * back-pressured ("ratio"), busy ("busyRatio") or idle ("idleRatio").
     */
    public Map<String, Object> backpressure(String jobId, String vertexId) {
        return restClient.get().uri("/jobs/{jobId}/vertices/{vertexId}/backpressure", jobId, vertexId)
                .retrieve().body(JSON_MAP);
    }

    /** Job state, e.g. RUNNING, FINISHED, FAILED. */
    public String jobState(String jobId) {
        Map<String, Object> body = restClient.get().uri("/jobs/{jobId}", jobId).retrieve().body(JSON_MAP);
        return body == null ? "UNKNOWN" : String.valueOf(body.get("state"));
    }

    /** Ids of the jars already uploaded to the JobManager (lost when the JobManager restarts). */
    public List<String> jarIds() {
        return list("/jars", "files").stream().map(jar -> String.valueOf(jar.get("id"))).toList();
    }

    public List<String> taskManagerIds() {
        return list("/taskmanagers", "taskmanagers").stream().map(tm -> String.valueOf(tm.get("id"))).toList();
    }

    /** Uploads the job jar; returns the jar id Flink assigned to it. */
    public String uploadJar(Path jar) {
        HttpHeaders partHeaders = new HttpHeaders();
        partHeaders.setContentType(MediaType.parseMediaType("application/x-java-archive"));
        MultiValueMap<String, Object> multipart = new LinkedMultiValueMap<>();
        multipart.add("jarfile", new HttpEntity<>(new FileSystemResource(jar), partHeaders));
        Map<String, Object> body = restClient.post()
                .uri("/jars/upload")
                .contentType(MediaType.MULTIPART_FORM_DATA)
                .body(multipart)
                .retrieve()
                .body(JSON_MAP);
        if (body == null || !"success".equals(body.get("status"))) {
            throw new IllegalStateException("Jar upload failed: " + body);
        }
        String filename = String.valueOf(body.get("filename"));
        return filename.substring(filename.lastIndexOf('/') + 1);
    }

    /** Starts an entry class of an uploaded jar with empty state; returns the new job id. */
    public String runJar(String jarId, String entryClass, List<String> programArgs, int parallelism) {
        return runJar(jarId, entryClass, programArgs, parallelism, null);
    }

    /**
     * Starts an entry class of an uploaded jar; returns the new job id.
     *
     * @param savepointPath when not null, the job starts with the state of this savepoint (or retained checkpoint)
     */
    public String runJar(String jarId, String entryClass, List<String> programArgs, int parallelism,
                         String savepointPath) {
        Map<String, Object> request = new HashMap<>();
        request.put("entryClass", entryClass);
        request.put("programArgsList", programArgs);
        request.put("parallelism", parallelism);
        if (savepointPath != null) {
            request.put("savepointPath", savepointPath);
            // Fail instead of silently dropping state that no operator of the new version claims.
            request.put("allowNonRestoredState", false);
        }
        Map<String, Object> body = restClient.post()
                .uri("/jars/{jarId}/run", jarId)
                .contentType(MediaType.APPLICATION_JSON)
                .body(request)
                .retrieve()
                .body(JSON_MAP);
        if (body == null || body.get("jobid") == null) {
            throw new IllegalStateException("Job start failed: " + body);
        }
        return String.valueOf(body.get("jobid"));
    }

    /** Starts a savepoint of a running job (it keeps running); returns the trigger id to poll. */
    public String triggerSavepoint(String jobId) {
        // No target directory: the cluster's execution.checkpointing.savepoint-dir (MinIO) is used.
        return requestId(restClient.post().uri("/jobs/{jobId}/savepoints", jobId)
                .contentType(MediaType.APPLICATION_JSON)
                .body(Map.of("cancel-job", false))
                .retrieve()
                .body(JSON_MAP));
    }

    /** Takes a savepoint and then stops the job cleanly ("stop with savepoint"); returns the trigger id to poll. */
    public String stopWithSavepoint(String jobId) {
        return requestId(restClient.post().uri("/jobs/{jobId}/stop", jobId)
                .contentType(MediaType.APPLICATION_JSON)
                .body(Map.of("drain", false))
                .retrieve()
                .body(JSON_MAP));
    }

    /**
     * Status of a savepoint trigger: status.id is IN_PROGRESS or COMPLETED; when completed, operation.location
     * holds the savepoint path, or operation.failure-cause the error.
     */
    public Map<String, Object> savepointStatus(String jobId, String triggerId) {
        return restClient.get().uri("/jobs/{jobId}/savepoints/{triggerId}", jobId, triggerId)
                .retrieve().body(JSON_MAP);
    }

    /** Deletes a savepoint's files (asynchronously, done by the JobManager). */
    public void disposeSavepoint(String savepointPath) {
        restClient.post().uri("/savepoint-disposal")
                .contentType(MediaType.APPLICATION_JSON)
                .body(Map.of("savepoint-path", savepointPath))
                .retrieve()
                .toBodilessEntity();
    }

    /** Newest completed checkpoint of a job (also of a failed/cancelled one, kept in MinIO); empty if unknown. */
    @SuppressWarnings("unchecked")
    public Optional<RetainedCheckpoint> latestCheckpoint(String jobId) {
        try {
            Map<String, Object> body = restClient.get().uri("/jobs/{jobId}/checkpoints", jobId).retrieve().body(JSON_MAP);
            Object latest = body == null ? null : body.get("latest");
            Object completed = latest instanceof Map<?, ?> l ? ((Map<String, Object>) l).get("completed") : null;
            if (completed instanceof Map<?, ?> c && c.get("external_path") != null) {
                return Optional.of(new RetainedCheckpoint(String.valueOf(c.get("external_path")),
                        ((Number) c.get("latest_ack_timestamp")).longValue()));
            }
        } catch (RestClientException e) {
            // The JobManager no longer knows the job (e.g. it was restarted).
        }
        return Optional.empty();
    }

    /** @param completedAtMs when the checkpoint was completed (epoch millis) */
    public record RetainedCheckpoint(String path, long completedAtMs) {
    }

    private static String requestId(Map<String, Object> body) {
        if (body == null || body.get("request-id") == null) {
            throw new IllegalStateException("Savepoint trigger failed: " + body);
        }
        return String.valueOf(body.get("request-id"));
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> list(String uri, String field) {
        Map<String, Object> body = restClient.get().uri(uri).retrieve().body(JSON_MAP);
        return body == null ? List.of() : (List<Map<String, Object>>) body.getOrDefault(field, List.of());
    }
}
