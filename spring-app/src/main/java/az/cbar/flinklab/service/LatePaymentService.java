package az.cbar.flinklab.service;

import az.cbar.flinklab.model.Payment;
import az.cbar.flinklab.repository.LatePaymentRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * Consumes "payments-late": payments that reached Flink after their window was final (later than the allowed
 * lateness). Flink did not count them in any aggregate; in a real system they would go to a reconciliation process.
 */
@Service
public class LatePaymentService {

    private static final Logger log = LoggerFactory.getLogger(LatePaymentService.class);

    private final LatePaymentRepository repository;
    private final JsonMapper jsonMapper;

    public LatePaymentService(LatePaymentRepository repository, JsonMapper jsonMapper) {
        this.repository = repository;
        this.jsonMapper = jsonMapper;
    }

    @KafkaListener(topics = "${app.topics.late}")
    public void onLatePayment(String message) {
        try {
            Payment payment = jsonMapper.readValue(message, Payment.class);
            repository.save(payment);
            log.warn("TOO LATE payment id={} account={} amount={} happened {} s ago - not in any window",
                    payment.id(), payment.fromAccount(), payment.amount(),
                    Duration.between(Instant.ofEpochMilli(payment.timestamp()), Instant.now()).toSeconds());
        } catch (JacksonException e) {
            log.warn("Skipping invalid late payment message: {}", message, e);
        }
    }

    public List<Payment> latest(int limit) {
        return repository.findLatest(limit);
    }
}
