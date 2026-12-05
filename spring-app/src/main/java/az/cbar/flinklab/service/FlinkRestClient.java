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

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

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

    /** Starts an entry class of an uploaded jar; returns the new job id. */
    public String runJar(String jarId, String entryClass, List<String> programArgs, int parallelism) {
        Map<String, Object> request = Map.of(
                "entryClass", entryClass,
                "programArgsList", programArgs,
                "parallelism", parallelism);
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

    public void cancelJob(String jobId) {
        restClient.patch().uri("/jobs/{jobId}?mode=cancel", jobId).retrieve().toBodilessEntity();
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> list(String uri, String field) {
        Map<String, Object> body = restClient.get().uri(uri).retrieve().body(JSON_MAP);
        return body == null ? List.of() : (List<Map<String, Object>>) body.getOrDefault(field, List.of());
    }
}
