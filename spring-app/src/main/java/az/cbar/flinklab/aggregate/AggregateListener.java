package az.cbar.flinklab.aggregate;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedDeque;

/** Reads what Flink computed and keeps the latest results in memory for the REST API. */
@Component
public class AggregateListener {

    private static final Logger log = LoggerFactory.getLogger(AggregateListener.class);
    private static final int MAX_KEPT = 500;

    private final JsonMapper jsonMapper;
    private final Deque<AccountAggregate> latest = new ConcurrentLinkedDeque<>();

    public AggregateListener(JsonMapper jsonMapper) {
        this.jsonMapper = jsonMapper;
    }

    @KafkaListener(topics = "${app.topics.aggregates}")
    public void onAggregate(String message) {
        try {
            AccountAggregate aggregate = jsonMapper.readValue(message, AccountAggregate.class);
            latest.addFirst(aggregate);
            while (latest.size() > MAX_KEPT) {
                latest.pollLast();
            }
            if (aggregate.suspicious()) {
                log.warn("SUSPICIOUS account={} total={} count={} window=[{}..{}]", aggregate.account(),
                        aggregate.totalAmount(), aggregate.paymentCount(), aggregate.windowStart(),
                        aggregate.windowEnd());
            } else {
                log.info("aggregate account={} total={} count={}", aggregate.account(), aggregate.totalAmount(),
                        aggregate.paymentCount());
            }
        } catch (JacksonException e) {
            log.warn("Skipping invalid aggregate message: {}", message, e);
        }
    }

    public List<AccountAggregate> latest(int limit, boolean suspiciousOnly) {
        List<AccountAggregate> result = new ArrayList<>();
        for (AccountAggregate aggregate : latest) {
            if (result.size() >= limit) {
                break;
            }
            if (!suspiciousOnly || aggregate.suspicious()) {
                result.add(aggregate);
            }
        }
        return result;
    }
}
