package az.cbar.flinklab.service;

import az.cbar.flinklab.config.AppProperties;
import az.cbar.flinklab.model.Payment;
import az.cbar.flinklab.model.PaymentRequest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadLocalRandom;

/** Publishes payments to the "payments" topic, which the Flink job reads. */
@Service
public class PaymentService {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final JsonMapper jsonMapper;
    private final String topic;

    public PaymentService(KafkaTemplate<String, String> kafkaTemplate, JsonMapper jsonMapper, AppProperties props) {
        this.kafkaTemplate = kafkaTemplate;
        this.jsonMapper = jsonMapper;
        this.topic = props.topics().payments();
    }

    public Payment send(PaymentRequest request) {
        Payment payment = new Payment(
                UUID.randomUUID().toString(),
                request.fromAccount(),
                request.toAccount(),
                request.amount(),
                request.currency() == null ? "AZN" : request.currency(),
                System.currentTimeMillis());
        // Key = sender account: all payments of one account go to the same partition, in order.
        publish(payment).join();
        return payment;
    }

    /** Random payments between a few accounts, to see Flink windows fill up. */
    public List<Payment> generate(int count, int accounts) {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        List<Payment> payments = new ArrayList<>(count);
        List<CompletableFuture<SendResult<String, String>>> futures = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            String from = "AZ-ACC-" + (1 + random.nextInt(accounts));
            String to = "AZ-ACC-" + (1 + random.nextInt(accounts));
            BigDecimal amount = BigDecimal.valueOf(random.nextDouble(10, 20_000)).setScale(2, RoundingMode.HALF_UP);
            Payment payment = new Payment(UUID.randomUUID().toString(), from, to, amount, "AZN",
                    System.currentTimeMillis());
            payments.add(payment);
            futures.add(publish(payment));
        }
        CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new)).join();
        return payments;
    }

    private CompletableFuture<SendResult<String, String>> publish(Payment payment) {
        return kafkaTemplate.send(topic, payment.fromAccount(), jsonMapper.writeValueAsString(payment));
    }
}
