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
        assertEquals("mongodb://mongo:27017", config.mongo().uri());
        assertEquals("users", config.orderHistory().usersTopic());
        assertEquals("orders", config.orderHistory().ordersTopic());
        assertEquals("order_history", config.orderHistory().collection());
        assertEquals(30, config.orderHistory().orderTtlDays());
    }

    @Test
    void mongoPasswordIsHiddenInLogs() {
        MongoConfig mongo = new MongoConfig("mongodb://flink:p4ss@mongo.db.svc:27017", "flinklab");
        assertFalse(mongo.toString().contains("p4ss"));
        assertTrue(mongo.toString().contains("flink:***@mongo.db.svc"));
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
