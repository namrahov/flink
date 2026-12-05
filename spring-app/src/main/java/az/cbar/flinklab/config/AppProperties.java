package az.cbar.flinklab.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.List;

@ConfigurationProperties("app")
public record AppProperties(Topics topics, Sync sync, Flink flink, WordCount wordCount) {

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
                        long savepointIntervalMs, int savepointsToKeep, List<JobSpec> jobs) {
    }

    /** A long-running job of flink-job.jar that spring-app keeps running on the cluster. */
    public record JobSpec(String name, String entryClass, int parallelism, List<String> programArgs) {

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
