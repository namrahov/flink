package az.cbar.flinklab.flink;

import az.cbar.flinklab.config.AppProperties;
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

/** Makes sure the payment aggregation job is running on the Flink cluster. */
@Service
public class FlinkJobDeployer {

    private static final Logger log = LoggerFactory.getLogger(FlinkJobDeployer.class);
    private static final List<String> ACTIVE_STATES = List.of("CREATED", "INITIALIZING", "RUNNING", "RESTARTING");

    private final FlinkRestClient flink;
    private final AppProperties.Flink props;

    public FlinkJobDeployer(FlinkRestClient flink, AppProperties props) {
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

    public Optional<Map<String, Object>> activeJob() {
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
                + ". Build it first: mvnw -pl flink-job package");
    }

    public record DeployResult(String action, String jobId) {
    }
}
