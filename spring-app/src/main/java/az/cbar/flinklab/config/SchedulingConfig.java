package az.cbar.flinklab.config;

import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

/** Enables @Scheduled (PostgreSQL -> Kafka sync). */
@Configuration
@EnableScheduling
public class SchedulingConfig {
}
