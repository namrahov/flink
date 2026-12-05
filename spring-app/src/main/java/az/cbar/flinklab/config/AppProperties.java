package az.cbar.flinklab.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.List;

@ConfigurationProperties("app")
public record AppProperties(Topics topics, Flink flink, WordCount wordCount) {

    public record Topics(String payments, String aggregates, int partitions) {
    }

    public record Flink(
            String restUrl,
            String uiUrl,
            String jobJar,
            String jobName,
            String entryClass,
            int parallelism,
            List<String> programArgs,
            boolean autoDeploy
    ) {
    }

    /**
     * @param hostDir      where spring-app saves uploaded files (bind-mounted into the Flink containers)
     * @param containerDir the same directory as seen from inside the Flink containers
     */
    public record WordCount(String hostDir, String containerDir, String entryClass, int parallelism,
                            int waitSeconds) {
    }
}
