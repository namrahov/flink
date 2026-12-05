package az.cbar.flinklab.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.List;

@ConfigurationProperties("app")
public record AppProperties(Topics topics, Sync sync, Flink flink, WordCount wordCount) {

    /** @param late payments that reached Flink after their window was final */
    public record Topics(String payments, String aggregates, String late, String users, String orders,
                         int partitions) {
    }

    /** PostgreSQL -> Kafka sync of the users and orders tables. */
    public record Sync(boolean enabled, long initialDelayMs, long fixedDelayMs, int batchSize) {
    }

    public record Flink(String restUrl, String uiUrl, String jobJar, boolean autoDeploy, List<JobSpec> jobs) {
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
