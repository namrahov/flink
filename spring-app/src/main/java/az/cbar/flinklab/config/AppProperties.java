package az.cbar.flinklab.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.List;

@ConfigurationProperties("app")
public record AppProperties(Topics topics, Flink flink) {

    public record Topics(String payments, String aggregates, int partitions) {
    }

    public record Flink(
            String restUrl,
            String jobJar,
            String jobName,
            String entryClass,
            int parallelism,
            List<String> programArgs,
            boolean autoDeploy
    ) {
    }
}
