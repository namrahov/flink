package az.cbar.flink.config;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ConfigLoaderTest {

    @Test
    void bundledConfigUsesLabDefaultsWithoutEnvironment() {
        JobConfig config = ConfigLoader.load(new String[0], Map.of());

        assertEquals("kafka:29092", config.kafka().bootstrapServers());
        assertEquals("PLAINTEXT", config.kafka().securityProtocol());
        assertEquals("payments", config.paymentAggregation().inputTopic());
        assertEquals("payment-aggregates", config.paymentAggregation().outputTopic());
        assertEquals(10, config.paymentAggregation().windowSeconds());
        assertEquals(0, new BigDecimal("50000").compareTo(config.paymentAggregation().alertThreshold()));
        assertFalse(config.kafka().toClientProperties().containsKey("sasl.jaas.config"));
        assertEquals(600_000, config.kafka().transactionTimeoutMs());
        assertEquals("users", config.orderHistory().usersTopic());
        assertEquals("orders", config.orderHistory().ordersTopic());
        assertEquals("order-history", config.orderHistory().outputTopic());
        assertEquals(30, config.orderHistory().orderTtlDays());
        assertEquals(128, config.orderHistory().maxParallelism());
        assertEquals(128, config.paymentAggregation().maxParallelism());
    }

    @Test
    void environmentVariablesOverrideDefaultsAndEnableScram() {
        JobConfig config = ConfigLoader.load(new String[0], Map.of(
                "KAFKA_BOOTSTRAP_SERVERS", "my-cluster-kafka-bootstrap.kafka.svc:9093",
                "KAFKA_SECURITY_PROTOCOL", "SASL_SSL",
                "KAFKA_SASL_MECHANISM", "SCRAM-SHA-512",
                "KAFKA_USERNAME", "payment-aggregation",
                "KAFKA_PASSWORD", "s3cr$t"));

        Properties props = config.kafka().toClientProperties();
        assertEquals("my-cluster-kafka-bootstrap.kafka.svc:9093", config.kafka().bootstrapServers());
        assertEquals("SASL_SSL", props.getProperty("security.protocol"));
        assertTrue(props.getProperty("sasl.jaas.config").contains("ScramLoginModule"));
        assertTrue(props.getProperty("sasl.jaas.config").contains("password=\"s3cr$t\""));
        assertFalse(config.kafka().toString().contains("s3cr$t"));
    }
}
