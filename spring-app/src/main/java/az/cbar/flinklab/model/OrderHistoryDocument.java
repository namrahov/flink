package az.cbar.flinklab.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;
import org.springframework.data.mongodb.core.mapping.Field;
import org.springframework.data.mongodb.core.mapping.FieldType;

import java.math.BigDecimal;
import java.time.Instant;

/** A document of the MongoDB "order_history" collection: one order with its user (_id = order id). */
@Document(collection = "order_history")
public record OrderHistoryDocument(
        @Id Long id,
        Long orderId,
        String product,
        int quantity,
        @Field(targetType = FieldType.DECIMAL128) BigDecimal amount,
        String currency,
        String status,
        Instant orderCreatedAt,
        Instant orderUpdatedAt,
        UserInfo user,
        Instant syncedAt
) {

    /**
     * @param userId stored as "user.id". Named userId on purpose: Spring Data would map a nested property called
     *               "id" to "_id".
     */
    public record UserInfo(@Field("id") @JsonProperty("id") Long userId, String fullName, String email, String phone) {
    }

    public static OrderHistoryDocument from(OrderHistoryEvent event) {
        OrderEvent order = event.order();
        UserEvent user = event.user();
        return new OrderHistoryDocument(order.id(), order.id(), order.product(), order.quantity(), order.amount(),
                order.currency(), order.status(), toInstant(order.createdAt()), toInstant(order.updatedAt()),
                new UserInfo(user.id(), user.fullName(), user.email(), user.phone()),
                Instant.now());
    }

    private static Instant toInstant(String iso) {
        return iso == null || "null".equals(iso) ? null : Instant.parse(iso);
    }
}
