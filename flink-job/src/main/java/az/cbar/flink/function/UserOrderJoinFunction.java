package az.cbar.flink.function;

import az.cbar.flink.model.OrderEvent;
import az.cbar.flink.model.OrderHistory;
import az.cbar.flink.model.UserEvent;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;

/**
 * Joins the users stream with the orders stream on user id (orders.user_id -> users.id).
 *
 * <p>Both streams are keyed by user id, so for one user this function sees that user's rows and all of their
 * orders. Flink keeps per user, in fault-tolerant state:
 * <ul>
 *   <li>the latest version of the user,</li>
 *   <li>the latest version of each of their orders.</li>
 * </ul>
 * An order is emitted joined with its user as soon as both are known; an order that arrives before its user
 * waits in state. When a user changes (e.g. new phone), all of their orders are emitted again with the new user
 * data, so the documents in MongoDB stay current.
 */
public class UserOrderJoinFunction extends KeyedCoProcessFunction<Long, UserEvent, OrderEvent, OrderHistory> {

    private transient ValueState<UserEvent> user;
    private transient MapState<Long, OrderEvent> orders;

    @Override
    public void open(OpenContext openContext) {
        user = getRuntimeContext().getState(new ValueStateDescriptor<>("user", UserEvent.class));
        orders = getRuntimeContext().getMapState(new MapStateDescriptor<>("orders", Long.class, OrderEvent.class));
    }

    /** A user row arrived (new or updated). */
    @Override
    public void processElement1(UserEvent newUser, Context ctx, Collector<OrderHistory> out) throws Exception {
        user.update(newUser);
        for (OrderEvent order : orders.values()) {
            out.collect(new OrderHistory(order, newUser));
        }
    }

    /** An order row arrived (new or updated). */
    @Override
    public void processElement2(OrderEvent order, Context ctx, Collector<OrderHistory> out) throws Exception {
        orders.put(order.id(), order);
        UserEvent knownUser = user.value();
        if (knownUser != null) {
            out.collect(new OrderHistory(order, knownUser));
        }
    }
}
