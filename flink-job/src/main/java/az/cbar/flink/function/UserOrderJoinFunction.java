package az.cbar.flink.function;

import az.cbar.flink.model.OrderEvent;
import az.cbar.flink.model.OrderHistory;
import az.cbar.flink.model.UserEvent;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;

import java.time.Duration;
import java.util.Map;

/**
 * Joins the users stream with the orders stream on user id (orders.user_id -> users.id).
 *
 * <p>Both streams are keyed by user id, so for one user this function sees that user's rows and all of their
 * orders. Flink keeps per user, in fault-tolerant state:
 * <ul>
 *   <li>the latest version of the user (kept without time limit: orders that arrive later need it),</li>
 *   <li>the latest version of each of their orders, each removed {@code orderTtl} after its last change
 *       (State TTL), so the state does not grow forever.</li>
 * </ul>
 * An order is emitted joined with its user as soon as both are known; an order that arrives before its user
 * waits in state. When a user changes (e.g. new phone), all of their orders still in state are emitted again with
 * the new user data, so those documents in MongoDB stay current. Orders older than the TTL keep the user data they
 * were last written with.
 */
public class UserOrderJoinFunction extends KeyedCoProcessFunction<Long, UserEvent, OrderEvent, OrderHistory> {

    private final Duration orderTtl;

    private transient ValueState<UserEvent> user;
    private transient MapState<Long, OrderEvent> orders;
    /**
     * Orders saved by the version without TTL. Flink cannot add TTL to an existing state, so the TTL state has a new
     * name ("orders-ttl") and each user's old entries are moved into it the next time that user is touched.
     */
    private transient MapState<Long, OrderEvent> ordersWithoutTtl;

    public UserOrderJoinFunction(Duration orderTtl) {
        this.orderTtl = orderTtl;
    }

    @Override
    public void open(OpenContext openContext) {
        user = getRuntimeContext().getState(new ValueStateDescriptor<>("user", UserEvent.class));

        StateTtlConfig ttl = StateTtlConfig.newBuilder(orderTtl)
                // The clock restarts whenever the order is written again (new status, amount ...).
                .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                // An expired order is never returned, even if it has not been physically removed yet.
                .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                // RocksDB drops expired entries while compacting its files (re-reads the time every 1000 entries).
                .cleanupInRocksdbCompactFilter(1000)
                .build();
        MapStateDescriptor<Long, OrderEvent> ordersDescriptor =
                new MapStateDescriptor<>("orders-ttl", Long.class, OrderEvent.class);
        ordersDescriptor.enableTimeToLive(ttl);
        orders = getRuntimeContext().getMapState(ordersDescriptor);

        ordersWithoutTtl = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("orders", Long.class, OrderEvent.class));
    }

    /** A user row arrived (new or updated). */
    @Override
    public void processElement1(UserEvent newUser, Context ctx, Collector<OrderHistory> out) throws Exception {
        moveOrdersWithoutTtl();
        user.update(newUser);
        for (OrderEvent order : orders.values()) {
            out.collect(new OrderHistory(order, newUser));
        }
    }

    /** An order row arrived (new or updated). */
    @Override
    public void processElement2(OrderEvent order, Context ctx, Collector<OrderHistory> out) throws Exception {
        moveOrdersWithoutTtl();
        orders.put(order.id(), order);
        UserEvent knownUser = user.value();
        if (knownUser != null) {
            out.collect(new OrderHistory(order, knownUser));
        }
    }

    /** One-time move of this user's orders from the old state without TTL; they start a fresh TTL period. */
    private void moveOrdersWithoutTtl() throws Exception {
        if (!ordersWithoutTtl.isEmpty()) {
            for (Map.Entry<Long, OrderEvent> entry : ordersWithoutTtl.entries()) {
                orders.put(entry.getKey(), entry.getValue());
            }
            ordersWithoutTtl.clear();
        }
    }
}
