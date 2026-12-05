package az.cbar.flinklab.service;

import az.cbar.flinklab.config.AppProperties;
import az.cbar.flinklab.model.DeployResult;
import az.cbar.flinklab.model.FlinkJobVersion;
import az.cbar.flinklab.model.FlinkSavepoint;
import az.cbar.flinklab.model.VertexBackpressure;
import az.cbar.flinklab.repository.FlinkJobVersionRepository;
import az.cbar.flinklab.repository.FlinkSavepointRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Keeps the long-running jobs of app.flink.jobs running on the Docker Flink cluster, the way the Kubernetes Flink
 * operator does in production. Nothing has to be called by hand:
 * <ul>
 *   <li><b>Reconcile</b> (on startup and every reconcile-interval-ms): a job that does not run is started from its
 *       newest state (retained checkpoint of its last run, or savepoint); a job running an older build of
 *       flink-job.jar is upgraded: stop with savepoint, then start the new jar from that savepoint.</li>
 *   <li><b>Periodic savepoints</b> (every savepoint-interval-ms) of every running job; only the newest
 *       savepoints-to-keep are kept, older ones are deleted from MinIO.</li>
 * </ul>
 * Checkpoints themselves are taken by Flink every 10 s and written to MinIO (see docker-compose.yml).
 * Also submits other entry classes (e.g. WordCountJob) on demand.
 */
@Service
public class FlinkJobService {

    private static final Logger log = LoggerFactory.getLogger(FlinkJobService.class);
    private static final List<String> ACTIVE_STATES = List.of("CREATED", "INITIALIZING", "RUNNING", "RESTARTING");
    private static final Duration SAVEPOINT_TIMEOUT = Duration.ofMinutes(2);
    private static final Duration JAR_SETTLE_TIME = Duration.ofSeconds(5);

    private final FlinkRestClient flink;
    private final FlinkSavepointRepository savepoints;
    private final FlinkJobVersionRepository versions;
    private final AppProperties.Flink props;

    private String jarId;
    private long jarModified;
    private String jarSha256;

    public FlinkJobService(FlinkRestClient flink, FlinkSavepointRepository savepoints,
                           FlinkJobVersionRepository versions, AppProperties props) {
        this.flink = flink;
        this.savepoints = savepoints;
        this.versions = versions;
        this.props = props.flink();
    }

    @EventListener(ApplicationReadyEvent.class)
    public void reconcileOnStartup() {
        reconcileAll();
    }

    @Scheduled(initialDelayString = "${app.flink.reconcile-interval-ms}",
            fixedDelayString = "${app.flink.reconcile-interval-ms}")
    public void scheduledReconcile() {
        reconcileAll();
    }

    @Scheduled(initialDelayString = "${app.flink.savepoint-interval-ms}",
            fixedDelayString = "${app.flink.savepoint-interval-ms}")
    public synchronized void periodicSavepoints() {
        if (!props.autoDeploy()) {
            return;
        }
        for (AppProperties.JobSpec spec : props.jobs()) {
            activeJobId(spec.name()).ifPresent(jobId -> {
                try {
                    String location = awaitSavepoint(jobId, flink.triggerSavepoint(jobId));
                    savepoints.save(new FlinkSavepoint(spec.name(), jobId, location));
                    log.info("Periodic savepoint of '{}': {}", spec.name(), location);
                    deleteOldSavepoints(spec.name());
                } catch (RuntimeException e) {
                    log.warn("Periodic savepoint of '{}' failed: {}", spec.name(), e.getMessage());
                }
            });
        }
    }

    /** Submits an entry class of flink-job.jar with empty state (e.g. WordCountJob); returns the job id. */
    public synchronized String submit(String entryClass, List<String> programArgs, int parallelism) {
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

    /**
     * Back pressure of every task of every running job. A back-pressured task is not slow itself: the task after
     * it is (busy close to 100 %); that one needs more parallelism or a faster implementation.
     */
    public List<VertexBackpressure> backpressure() {
        List<VertexBackpressure> result = new ArrayList<>();
        for (Map<String, Object> job : flink.jobs()) {
            if (!"RUNNING".equals(job.get("state"))) {
                continue;
            }
            String jobId = String.valueOf(job.get("jid"));
            for (Map<String, Object> vertex : flink.vertices(jobId)) {
                Map<String, Object> bp = flink.backpressure(jobId, String.valueOf(vertex.get("id")));
                result.add(new VertexBackpressure(String.valueOf(job.get("name")), String.valueOf(vertex.get("name")),
                        ((Number) vertex.get("parallelism")).intValue(),
                        String.valueOf(bp.getOrDefault("backpressureLevel", "unknown")),
                        maxOfSubtasks(bp, "ratio"), maxOfSubtasks(bp, "busyRatio"), maxOfSubtasks(bp, "idleRatio")));
            }
        }
        return result;
    }

    @SuppressWarnings("unchecked")
    private static double maxOfSubtasks(Map<String, Object> backpressure, String field) {
        Object subtasks = backpressure.get("subtasks");
        if (!(subtasks instanceof List<?> list)) {
            return 0;
        }
        return list.stream()
                .map(s -> ((Map<String, Object>) s).get(field))
                .filter(Number.class::isInstance)
                .mapToDouble(v -> ((Number) v).doubleValue())
                .max().orElse(0);
    }

    private synchronized void reconcileAll() {
        if (!props.autoDeploy()) {
            return;
        }
        for (AppProperties.JobSpec spec : props.jobs()) {
            try {
                Optional<DeployResult> result = reconcile(spec);
                result.ifPresent(r -> log.info("Flink job '{}': {} (jobId={}{})", r.name(), r.action(), r.jobId(),
                        r.restoredFrom() == null ? "" : ", from " + r.restoredFrom()));
            } catch (RuntimeException | LinkageError e) {
                // The app still works as a Kafka producer/consumer; the next reconcile tries again.
                log.warn("Could not reconcile Flink job '{}': {}", spec.name(), e.getMessage());
            }
        }
    }

    /**
     * One job: nothing to do (empty), started/restored, or restarted from a savepoint because the jar ("upgraded"),
     * the parallelism ("rescaled") or the program arguments ("reconfigured") differ from how it is running.
     */
    private Optional<DeployResult> reconcile(AppProperties.JobSpec spec) {
        String sha = currentJarSha256();
        String args = String.join(" ", spec.argsOrEmpty());
        Optional<FlinkJobVersion> version = versions.findById(spec.name());
        Optional<String> running = activeJobId(spec.name());

        if (running.isPresent()) {
            String change = change(version, sha, spec.parallelism(), args);
            if (change == null) {
                return Optional.empty();
            }
            // Restart keeping the state. Upload the new jar first, so a failed upload never leaves the job stopped.
            // The savepoint can be restored with a different parallelism (up to the job's max parallelism).
            ensureJarUploaded();
            String oldJobId = running.get();
            String savepoint = awaitSavepoint(oldJobId, flink.stopWithSavepoint(oldJobId));
            savepoints.save(new FlinkSavepoint(spec.name(), oldJobId, savepoint));
            String newJobId = start(spec, sha, args, savepoint);
            return Optional.of(new DeployResult(spec.name(), change, newJobId, savepoint));
        }

        String restoreFrom = newestState(spec.name(), version.map(FlinkJobVersion::getFlinkJobId)).orElse(null);
        String jobId = start(spec, sha, args, restoreFrom);
        return Optional.of(new DeployResult(spec.name(), restoreFrom == null ? "started" : "restored", jobId,
                restoreFrom));
    }

    /** What differs between the running job and the configuration, or null when nothing does. */
    private static String change(Optional<FlinkJobVersion> version, String sha, int parallelism, String args) {
        if (version.isEmpty() || !version.get().getJarSha256().equals(sha)) {
            return "upgraded";      // rebuilt jar, or the running build is unknown
        }
        if (!Integer.valueOf(parallelism).equals(version.get().getParallelism())) {
            return "rescaled to parallelism " + parallelism;
        }
        if (!args.equals(version.get().getProgramArgs())) {
            return "reconfigured";
        }
        return null;
    }

    private String start(AppProperties.JobSpec spec, String sha, String args, String restoreFrom) {
        String jobId = flink.runJar(ensureJarUploaded(), spec.entryClass(), spec.argsOrEmpty(), spec.parallelism(),
                restoreFrom);
        versions.save(new FlinkJobVersion(spec.name(), sha, spec.parallelism(), args, jobId));
        return jobId;
    }

    /**
     * Newest state to restore a stopped job from: the last retained checkpoint of its previous run (the job failed
     * or was cancelled) or its newest savepoint, whichever is more recent. Empty: start with empty state.
     */
    private Optional<String> newestState(String name, Optional<String> previousJobId) {
        Optional<FlinkSavepoint> savepoint = savepoints.findFirstByJobNameOrderByCreatedAtDesc(name);
        Optional<FlinkRestClient.RetainedCheckpoint> checkpoint = previousJobId.flatMap(flink::latestCheckpoint);
        if (checkpoint.isPresent() && (savepoint.isEmpty()
                || checkpoint.get().completedAtMs() > savepoint.get().getCreatedAt().toEpochMilli())) {
            return Optional.of(checkpoint.get().path());
        }
        return savepoint.map(FlinkSavepoint::getLocation);
    }

    private void deleteOldSavepoints(String name) {
        List<FlinkSavepoint> all = savepoints.findByJobNameOrderByCreatedAtDesc(name);
        for (FlinkSavepoint old : all.subList(Math.min(props.savepointsToKeep(), all.size()), all.size())) {
            try {
                flink.disposeSavepoint(old.getLocation());
                savepoints.delete(old);
                log.info("Deleted old savepoint of '{}': {}", name, old.getLocation());
            } catch (RuntimeException e) {
                log.warn("Could not delete savepoint {}: {}", old.getLocation(), e.getMessage());
            }
        }
    }

    private String awaitSavepoint(String jobId, String triggerId) {
        Instant deadline = Instant.now().plus(SAVEPOINT_TIMEOUT);
        while (Instant.now().isBefore(deadline)) {
            Map<String, Object> status = flink.savepointStatus(jobId, triggerId);
            if ("COMPLETED".equals(nested(status, "status", "id"))) {
                Object location = nested(status, "operation", "location");
                if (location == null) {
                    throw new IllegalStateException("Savepoint of job " + jobId + " failed: "
                            + nested(status, "operation", "failure-cause"));
                }
                return location.toString();
            }
            sleep(500);
        }
        throw new IllegalStateException("Savepoint of job " + jobId + " did not finish within " + SAVEPOINT_TIMEOUT);
    }

    @SuppressWarnings("unchecked")
    private static Object nested(Map<String, Object> map, String outer, String inner) {
        Object value = map == null ? null : map.get(outer);
        return value instanceof Map<?, ?> m ? ((Map<String, Object>) m).get(inner) : null;
    }

    private Optional<String> activeJobId(String jobName) {
        return flink.jobs().stream()
                .filter(job -> jobName.equals(job.get("name")))
                .filter(job -> ACTIVE_STATES.contains(String.valueOf(job.get("state"))))
                .map(job -> String.valueOf(job.get("jid")))
                .findFirst();
    }

    /**
     * Uploads flink-job.jar and reuses the upload; uploads again when the jar file was rebuilt or the JobManager
     * no longer has it (e.g. after a restart).
     */
    private String ensureJarUploaded() {
        currentJarSha256();   // forgets the upload when the jar file changed
        if (jarId == null || !flink.jarIds().contains(jarId)) {
            jarId = flink.uploadJar(resolveJar());
        }
        return jarId;
    }

    /**
     * SHA-256 of flink-job.jar, recomputed only when the file changes. A jar modified less than JAR_SETTLE_TIME ago
     * may still be being written by Gradle: the previous build is used until the file is quiet.
     */
    private String currentJarSha256() {
        Path jar = resolveJar();
        long modified = lastModified(jar);
        if (jarSha256 == null || modified != jarModified) {
            if (System.currentTimeMillis() - modified < JAR_SETTLE_TIME.toMillis()) {
                if (jarSha256 != null) {
                    return jarSha256;
                }
                throw new IllegalStateException("flink-job.jar is still being written; retrying on the next reconcile");
            }
            jarSha256 = sha256(jar);
            jarModified = modified;
            jarId = null;
        }
        return jarSha256;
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

    private static String sha256(Path file) {
        try (DigestInputStream in = new DigestInputStream(Files.newInputStream(file),
                MessageDigest.getInstance("SHA-256"))) {
            in.transferTo(OutputStream.nullOutputStream());
            return HexFormat.of().formatHex(in.getMessageDigest().digest());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static long lastModified(Path jar) {
        try {
            return Files.getLastModifiedTime(jar).toMillis();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for a savepoint", e);
        }
    }
}
