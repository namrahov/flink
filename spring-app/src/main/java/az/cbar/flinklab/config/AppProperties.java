package az.cbar.flinklab.config;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.util.List;

/** Validated on startup: a broken configuration stops the app with a clear message instead of failing later. */
@Validated
@ConfigurationProperties("app")
public record AppProperties(Topics topics, Sync sync, @Valid Flink flink, WordCount wordCount) {

    /**
     * @param late         payments that reached Flink after their window was final
     * @param orderHistory orders joined with their users by Flink, saved to MongoDB by spring-app
     */
    public record Topics(String payments, String aggregates, String late, String users, String orders,
                         String orderHistory, int partitions) {
    }

    /** PostgreSQL -> Kafka sync of the users and orders tables. */
    public record Sync(boolean enabled, long initialDelayMs, long fixedDelayMs, int batchSize) {
    }

    /**
     * @param autoDeploy          keep the jobs of {@code jobs} running (start, restore, upgrade) automatically
     * @param reconcileIntervalMs how often to check that every job runs the current jar
     * @param savepointIntervalMs how often to take a savepoint of every running job
     * @param savepointsToKeep    newest savepoints kept per job; older ones are deleted
     */
    public record Flink(String restUrl, String uiUrl, String jobJar, boolean autoDeploy, long reconcileIntervalMs,
                        long savepointIntervalMs, int savepointsToKeep, List<@Valid JobSpec> jobs) {
    }

    /**
     * A long-running job of flink-job.jar that spring-app keeps running on the cluster.
     * Note: Spring binds a list from one property source only. Overriding a single entry on the command line
     * (--app.flink.jobs[0].parallelism=3) replaces the whole list, so give every field of every job there.
     */
    public record JobSpec(@NotBlank String name, @NotBlank String entryClass, @Min(1) int parallelism,
                          List<String> programArgs) {

        public List<String> argsOrEmpty() {
            return programArgs == null ? List.of() : programArgs;
        }
    }

    /**
     * @param hostDir      where spring-app saves uploaded files (bind-mounted into the Flink containers)
     * @param containerDir the same directory as seen from inside the Flink containers
     */
    public record WordCount(String hostDir, String containerDir, String entryClass, int parallelism,
                            int waitSeconds) {
    }
}
