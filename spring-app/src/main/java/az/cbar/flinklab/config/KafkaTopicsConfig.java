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
        return topic(props.topics().payments(), props);
    }

    @Bean
    NewTopic aggregatesTopic(AppProperties props) {
        return topic(props.topics().aggregates(), props);
    }

    @Bean
    NewTopic lateTopic(AppProperties props) {
        return topic(props.topics().late(), props);
    }

    @Bean
    NewTopic usersTopic(AppProperties props) {
        return topic(props.topics().users(), props);
    }

    @Bean
    NewTopic ordersTopic(AppProperties props) {
        return topic(props.topics().orders(), props);
    }

    @Bean
    NewTopic orderHistoryTopic(AppProperties props) {
        return topic(props.topics().orderHistory(), props);
    }

    private static NewTopic topic(String name, AppProperties props) {
        return TopicBuilder.name(name)
                .partitions(props.topics().partitions())
                .replicas(1)
                .build();
    }
}
