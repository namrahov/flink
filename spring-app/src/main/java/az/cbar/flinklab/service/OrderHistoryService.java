package az.cbar.flinklab.service;

import az.cbar.flinklab.model.OrderHistoryDocument;
import az.cbar.flinklab.model.OrderHistoryEvent;
import az.cbar.flinklab.repository.OrderHistoryRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

import java.util.List;

/**
 * Consumes "order-history" (orders joined with their users by Flink) and saves each one to MongoDB.
 * save() replaces the document with the same _id (order id), so a repeated message changes nothing and a newer
 * version of the order overwrites the older one.
 */
@Service
public class OrderHistoryService {

    private static final Logger log = LoggerFactory.getLogger(OrderHistoryService.class);
    private static final Sort NEWEST_FIRST = Sort.by(Sort.Direction.DESC, "orderId");

    private final OrderHistoryRepository repository;
    private final JsonMapper jsonMapper;

    public OrderHistoryService(OrderHistoryRepository repository, JsonMapper jsonMapper) {
        this.repository = repository;
        this.jsonMapper = jsonMapper;
    }

    @KafkaListener(topics = "${app.topics.order-history}")
    public void onOrderHistory(String message) {
        try {
            OrderHistoryDocument document = OrderHistoryDocument.from(
                    jsonMapper.readValue(message, OrderHistoryEvent.class));
            repository.save(document);
            log.info("order_history saved: order={} product={} user={}", document.orderId(), document.product(),
                    document.user().fullName());
        } catch (JacksonException e) {
            log.warn("Skipping invalid order-history message: {}", message, e);
        }
    }

    /** Orders of one user, or of everyone when userId is null; newest order first. */
    public List<OrderHistoryDocument> find(Long userId, int limit) {
        PageRequest page = PageRequest.of(0, limit, NEWEST_FIRST);
        return userId == null ? repository.findAll(page).getContent() : repository.findByUserId(userId, page);
    }
}
