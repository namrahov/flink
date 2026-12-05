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

/**
 * Runs jobs from flink-job.jar on the Docker Flink cluster: keeps the long-running jobs of app.flink.jobs
 * (payment aggregation, order history) running and submits other entry classes (e.g. WordCountJob) on demand.
 */
@Service
public class FlinkJobService {

    private static final Logger log = LoggerFactory.getLogger(FlinkJobService.class);
    private static final List<String> ACTIVE_STATES = List.of("CREATED", "INITIALIZING", "RUNNING", "RESTARTING");

    private final FlinkRestClient flink;
    private final AppProperties.Flink props;
    private volatile String jarId;

    public FlinkJobService(FlinkRestClient flink, AppProperties props) {
        this.flink = flink;
        this.props = props.flink();
    }

    @EventListener(ApplicationReadyEvent.class)
    public void deployOnStartup() {
        if (!props.autoDeploy()) {
            return;
        }
        for (AppProperties.JobSpec spec : props.jobs()) {
            try {
                DeployResult result = deploy(spec);
                log.info("Flink job '{}': {} (jobId={})", result.name(), result.action(), result.jobId());
            } catch (RuntimeException | LinkageError e) {
                // The app still works as a Kafka producer/consumer; deploy later with POST /api/flink/deploy.
                log.warn("Could not deploy Flink job '{}' on startup: {}", spec.name(), e.getMessage());
            }
        }
    }

    /** Starts every job of app.flink.jobs that is not already running. */
    public List<DeployResult> deployAll() {
        return props.jobs().stream().map(this::deploy).toList();
    }

    private synchronized DeployResult deploy(AppProperties.JobSpec spec) {
        Optional<Map<String, Object>> active = activeJob(spec.name());
        if (active.isPresent()) {
            return new DeployResult(spec.name(), "already-running", String.valueOf(active.get().get("jid")));
        }
        String jobId = submit(spec.entryClass(), spec.argsOrEmpty(), spec.parallelism());
        return new DeployResult(spec.name(), "started", jobId);
    }

    /** Submits an entry class of flink-job.jar; returns the job id. */
    public String submit(String entryClass, List<String> programArgs, int parallelism) {
        return flink.runJar(ensureJarUploaded(), entryClass, programArgs, parallelism);
    }

    public String jobState(String jobId) {
        return flink.jobState(jobId);
    }

    public List<String> taskManagerIds() {
        return flink.taskManagerIds();
    }

    public String uiUrl() {
        return props.uiUrl();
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

    /** Uploads flink-job.jar once and reuses it; uploads again if the JobManager no longer has it (restart). */
    private synchronized String ensureJarUploaded() {
        if (jarId == null || !flink.jarIds().contains(jarId)) {
            jarId = flink.uploadJar(resolveJar());
        }
        return jarId;
    }

    private Optional<Map<String, Object>> activeJob(String jobName) {
        return flink.jobs().stream()
                .filter(job -> jobName.equals(job.get("name")))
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
