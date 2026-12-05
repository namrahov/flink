package az.cbar.flink.config;

import java.util.Properties;

/**
 * "kafka" section of application.yml: how every job of this jar connects to Kafka.
 *
 * @param transactionTimeoutMs timeout of the Kafka transactions the exactly-once sinks open per checkpoint; must be
 *                             longer than a checkpoint interval and not above the broker's transaction.max.timeout.ms
 */
public record KafkaConfig(
        String bootstrapServers,
        String securityProtocol,
        String saslMechanism,
        String username,
        String password,
        String sslTruststoreLocation,
        String sslTruststorePassword,
        long transactionTimeoutMs
) {

    /** Kafka client properties for security; bootstrap servers are set separately by the builders. */
    public Properties toClientProperties() {
        Properties props = new Properties();
        if (hasText(securityProtocol)) {
            props.setProperty("security.protocol", securityProtocol);
        }
        if (hasText(saslMechanism)) {
            props.setProperty("sasl.mechanism", saslMechanism);
            if (hasText(username)) {
                String loginModule = saslMechanism.startsWith("SCRAM")
                        ? "org.apache.kafka.common.security.scram.ScramLoginModule"
                        : "org.apache.kafka.common.security.plain.PlainLoginModule";
                props.setProperty("sasl.jaas.config", loginModule + " required username=\"" + username
                        + "\" password=\"" + password + "\";");
            }
        }
        if (hasText(sslTruststoreLocation)) {
            props.setProperty("ssl.truststore.location", sslTruststoreLocation);
            props.setProperty("ssl.truststore.password", sslTruststorePassword);
        }
        return props;
    }

    /** Never print passwords to the logs. */
    @Override
    public String toString() {
        return "KafkaConfig[bootstrapServers=" + bootstrapServers + ", securityProtocol=" + securityProtocol
                + ", saslMechanism=" + saslMechanism + ", username=" + username + ", password=***]";
    }

    private static boolean hasText(String value) {
        return value != null && !value.isBlank();
    }
}
