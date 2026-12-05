package az.cbar.flink.mongo;

import az.cbar.flink.model.OrderEvent;
import az.cbar.flink.model.OrderHistory;
import az.cbar.flink.model.UserEvent;

import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.BulkWriteOptions;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.ReplaceOneModel;
import com.mongodb.client.model.ReplaceOptions;
import com.mongodb.client.model.WriteModel;

import org.bson.Document;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;

/**
 * Writes OrderHistory records into a MongoDB collection, one document per order (_id = order id).
 * Upsert (replace-or-insert) makes repeated records harmless: the document just ends up with the newest data.
 * Records are buffered and written with bulkWrite; the buffer is flushed before every checkpoint, so nothing
 * acknowledged by a checkpoint is lost (at-least-once).
 *
 * <p>Written by hand because the official Flink MongoDB connector has no release for Flink 2.x yet.
 */
public class MongoOrderHistorySink implements Sink<OrderHistory> {

    private static final int MAX_BUFFERED = 500;

    private final String uri;
    private final String database;
    private final String collection;

    public MongoOrderHistorySink(String uri, String database, String collection) {
        this.uri = uri;
        this.database = database;
        this.collection = collection;
    }

    @Override
    public SinkWriter<OrderHistory> createWriter(WriterInitContext context) {
        return new Writer(MongoClients.create(uri), database, collection);
    }

    private static final class Writer implements SinkWriter<OrderHistory> {

        private final MongoClient client;
        private final MongoCollection<Document> target;
        private final List<WriteModel<Document>> buffer = new ArrayList<>();

        Writer(MongoClient client, String database, String collection) {
            this.client = client;
            this.target = client.getDatabase(database).getCollection(collection);
        }

        @Override
        public void write(OrderHistory element, Context context) {
            Document document = toDocument(element);
            buffer.add(new ReplaceOneModel<>(Filters.eq("_id", document.get("_id")), document,
                    new ReplaceOptions().upsert(true)));
            if (buffer.size() >= MAX_BUFFERED) {
                flushBuffer();
            }
        }

        /** Called before each checkpoint and at the end of input. */
        @Override
        public void flush(boolean endOfInput) {
            flushBuffer();
        }

        @Override
        public void close() {
            try {
                flushBuffer();
            } finally {
                client.close();
            }
        }

        private void flushBuffer() {
            if (!buffer.isEmpty()) {
                target.bulkWrite(buffer, new BulkWriteOptions().ordered(false));
                buffer.clear();
            }
        }

        private static Document toDocument(OrderHistory history) {
            OrderEvent order = history.order();
            UserEvent user = history.user();
            return new Document("_id", order.id())
                    .append("orderId", order.id())
                    .append("product", order.product())
                    .append("quantity", order.quantity())
                    .append("amount", order.amount())
                    .append("currency", order.currency())
                    .append("status", order.status())
                    .append("orderCreatedAt", toDate(order.createdAt()))
                    .append("orderUpdatedAt", toDate(order.updatedAt()))
                    .append("user", new Document("id", user.id())
                            .append("fullName", user.fullName())
                            .append("email", user.email())
                            .append("phone", user.phone()))
                    .append("syncedAt", new Date());
        }

        private static Date toDate(String isoInstant) {
            return isoInstant == null || "null".equals(isoInstant) ? null : Date.from(Instant.parse(isoInstant));
        }
    }
}
