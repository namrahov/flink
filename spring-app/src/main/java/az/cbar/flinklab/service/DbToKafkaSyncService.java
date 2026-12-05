package az.cbar.flinklab.service;

import az.cbar.flinklab.config.AppProperties;
import az.cbar.flinklab.model.OrderEvent;
import az.cbar.flinklab.model.SyncResult;
import az.cbar.flinklab.model.SyncState;
import az.cbar.flinklab.model.UserEvent;
import az.cbar.flinklab.repository.OrderRepository;
import az.cbar.flinklab.repository.SyncStateRepository;
import az.cbar.flinklab.repository.UserRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Slice;
import org.springframework.data.domain.Sort;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

/**
 * PostgreSQL -> Kafka: on a schedule (or POST /api/sync) sends users and orders created/updated since the
 * last run to the "users" and "orders" topics, batch by batch. OrderHistoryJob in Flink joins the two topics.
 *
 * <p>A watermark per table (sync_state.last_synced_at) remembers how far each table was sent. A run covers
 * rows with updated_at in (watermark, run start]; the watermark moves only after every batch was acknowledged
 * by Kafka, so a failed run is simply repeated next time (at-least-once; the Mongo upsert absorbs duplicates).
 */
@Service
public class DbToKafkaSyncService {

    private static final Logger log = LoggerFactory.getLogger(DbToKafkaSyncService.class);
    private static final Sort BY_UPDATED_AT = Sort.by("updatedAt", "id");

    private final UserRepository userRepository;
    private final OrderRepository orderRepository;
    private final SyncStateRepository syncStateRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final JsonMapper jsonMapper;
    private final AppProperties.Topics topics;
    private final AppProperties.Sync props;

    public DbToKafkaSyncService(UserRepository userRepository, OrderRepository orderRepository,
                                SyncStateRepository syncStateRepository, KafkaTemplate<String, String> kafkaTemplate,
                                JsonMapper jsonMapper, AppProperties props) {
        this.userRepository = userRepository;
        this.orderRepository = orderRepository;
        this.syncStateRepository = syncStateRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.jsonMapper = jsonMapper;
        this.topics = props.topics();
        this.props = props.sync();
    }

    @Scheduled(initialDelayString = "${app.sync.initial-delay-ms}", fixedDelayString = "${app.sync.fixed-delay-ms}")
    public void scheduledSync() {
        if (!props.enabled()) {
            return;
        }
        try {
            SyncResult result = syncAll();
            if (result.users() + result.orders() > 0) {
                log.info("Synced to Kafka: users={} orders={} in {} ms", result.users(), result.orders(),
                        result.durationMs());
            }
        } catch (RuntimeException e) {
            log.warn("PostgreSQL -> Kafka sync failed, will retry on the next run: {}", e.getMessage());
        }
    }

    /** Users first, so that most orders find their user already in Flink's state. */
    public synchronized SyncResult syncAll() {
        long started = System.currentTimeMillis();
        int users = syncTable("users",
                userRepository::findByUpdatedAtGreaterThanAndUpdatedAtLessThanEqual,
                user -> send(topics.users(), String.valueOf(user.getId()), UserEvent.from(user)));
        int orders = syncTable("orders",
                orderRepository::findByUpdatedAtGreaterThanAndUpdatedAtLessThanEqual,
                order -> send(topics.orders(), String.valueOf(order.getUserId()), OrderEvent.from(order)));
        return new SyncResult(users, orders, System.currentTimeMillis() - started);
    }

    private <T> int syncTable(String table, ChangedRowsQuery<T> query, Function<T, CompletableFuture<?>> sender) {
        Instant from = syncStateRepository.findById(table).map(SyncState::getLastSyncedAt).orElse(Instant.EPOCH);
        // PostgreSQL keeps microseconds; rows changed after this moment belong to the next run.
        Instant to = Instant.now().truncatedTo(ChronoUnit.MICROS);

        int sent = 0;
        Slice<T> batch;
        Pageable page = PageRequest.of(0, props.batchSize(), BY_UPDATED_AT);
        do {
            batch = query.find(from, to, page);
            List<CompletableFuture<?>> acks = batch.getContent().stream().map(sender).toList();
            // Wait until Kafka has the whole batch before reading the next one.
            CompletableFuture.allOf(acks.toArray(CompletableFuture[]::new)).join();
            sent += batch.getNumberOfElements();
            page = batch.nextPageable();
        } while (batch.hasNext());

        syncStateRepository.save(new SyncState(table, to));
        return sent;
    }

    private CompletableFuture<?> send(String topic, String key, Object event) {
        return kafkaTemplate.send(topic, key, jsonMapper.writeValueAsString(event));
    }

    @FunctionalInterface
    private interface ChangedRowsQuery<T> {
        Slice<T> find(Instant from, Instant to, Pageable pageable);
    }
}
