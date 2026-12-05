package az.cbar.flinklab.service;

import az.cbar.flinklab.model.AccountAggregate;
import az.cbar.flinklab.repository.AggregateRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

import java.util.List;

/** Consumes what Flink computed ("payment-aggregates") and serves the latest results. */
@Service
public class AggregateService {

    private static final Logger log = LoggerFactory.getLogger(AggregateService.class);

    private final AggregateRepository repository;
    private final JsonMapper jsonMapper;

    public AggregateService(AggregateRepository repository, JsonMapper jsonMapper) {
        this.repository = repository;
        this.jsonMapper = jsonMapper;
    }

    @KafkaListener(topics = "${app.topics.aggregates}")
    public void onAggregate(String message) {
        try {
            AccountAggregate aggregate = jsonMapper.readValue(message, AccountAggregate.class);
            repository.save(aggregate);
            String kind = aggregate.lateUpdate() ? "LATE UPDATE of window" : "window";
            if (aggregate.suspicious()) {
                log.warn("SUSPICIOUS {} account={} total={} count={} window=[{}..{}]", kind, aggregate.account(),
                        aggregate.totalAmount(), aggregate.paymentCount(), aggregate.windowStart(),
                        aggregate.windowEnd());
            } else {
                log.info("{} account={} total={} count={}", kind, aggregate.account(), aggregate.totalAmount(),
                        aggregate.paymentCount());
            }
        } catch (JacksonException e) {
            log.warn("Skipping invalid aggregate message: {}", message, e);
        }
    }

    public List<AccountAggregate> latest(int limit, boolean suspiciousOnly) {
        return repository.findLatest(limit, suspiciousOnly);
    }
}
