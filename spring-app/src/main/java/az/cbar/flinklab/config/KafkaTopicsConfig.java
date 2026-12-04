package az.cbar.flinklab.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/** KafkaAdmin creates these topics on startup if they do not exist yet. */
@Configuration
public class KafkaTopicsConfig {

    @Bean
    NewTopic paymentsTopic(AppProperties props) {
        return TopicBuilder.name(props.topics().payments())
                .partitions(props.topics().partitions())
                .replicas(1)
                .build();
    }

    @Bean
    NewTopic aggregatesTopic(AppProperties props) {
        return TopicBuilder.name(props.topics().aggregates())
                .partitions(props.topics().partitions())
                .replicas(1)
                .build();
    }
}
