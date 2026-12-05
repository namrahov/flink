package az.cbar.flinklab.service;

import az.cbar.flinklab.config.AppProperties;
import az.cbar.flinklab.model.DeployResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Service;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Deploys, lists and cancels the payment aggregation job on the Docker Flink cluster. */
@Service
public class FlinkJobService {

    private static final Logger log = LoggerFactory.getLogger(FlinkJobService.class);
    private static final List<String> ACTIVE_STATES = List.of("CREATED", "INITIALIZING", "RUNNING", "RESTARTING");

    private final FlinkRestClient flink;
    private final AppProperties.Flink props;

    public FlinkJobService(FlinkRestClient flink, AppProperties props) {
        this.flink = flink;
        this.props = props.flink();
    }

    @EventListener(ApplicationReadyEvent.class)
    public void deployOnStartup() {
        if (!props.autoDeploy()) {
            return;
        }
        try {
            DeployResult result = deploy();
            log.info("Flink job '{}': {} (jobId={})", props.jobName(), result.action(), result.jobId());
        } catch (RuntimeException | LinkageError e) {
            // The app still works as a Kafka producer/consumer; deploy later with POST /api/flink/deploy.
            log.warn("Could not deploy Flink job on startup: {}", e.getMessage());
        }
    }

    public synchronized DeployResult deploy() {
        Optional<Map<String, Object>> active = activeJob();
        if (active.isPresent()) {
            return new DeployResult("already-running", String.valueOf(active.get().get("jid")));
        }
        Path jar = resolveJar();
        String jarId = flink.uploadJar(jar);
        String jobId = flink.runJar(jarId, props.entryClass(), props.programArgs(), props.parallelism());
        return new DeployResult("started", jobId);
    }

    public Map<String, Object> overview() {
        return flink.overview();
    }

    public List<Map<String, Object>> jobs() {
        return flink.jobs();
    }

    public void cancel(String jobId) {
        flink.cancelJob(jobId);
    }

    private Optional<Map<String, Object>> activeJob() {
        return flink.jobs().stream()
                .filter(job -> props.jobName().equals(job.get("name")))
                .filter(job -> ACTIVE_STATES.contains(String.valueOf(job.get("state"))))
                .findFirst();
    }

    /** IntelliJ may start the app from the project root or from the spring-app module directory. */
    private Path resolveJar() {
        Path configured = Path.of(props.jobJar());
        for (Path candidate : List.of(configured, Path.of("..").resolve(configured))) {
            if (Files.isRegularFile(candidate)) {
                return candidate.toAbsolutePath().normalize();
            }
        }
        throw new IllegalStateException("Flink job jar not found: " + configured.toAbsolutePath()
                + ". Build it first: gradlew :flink-job:shadowJar");
    }
}
