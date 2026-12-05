package az.cbar.flink.function;

import az.cbar.flink.model.AccountWindowAggregate;
import az.cbar.flink.model.PaymentStats;

import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.math.BigDecimal;

/**
 * Turns a window's stats into the output record and flags it when the total reaches the threshold.
 * A per-window flag remembers whether this window has fired before, so a second firing (caused by a late payment
 * within allowed lateness) is marked lateUpdate = true.
 */
public class ToAccountAggregateFunction
        extends ProcessWindowFunction<PaymentStats, AccountWindowAggregate, String, TimeWindow> {

    private static final ValueStateDescriptor<Boolean> FIRED = new ValueStateDescriptor<>("fired", Boolean.class);

    private final BigDecimal alertThreshold;

    public ToAccountAggregateFunction(BigDecimal alertThreshold) {
        this.alertThreshold = alertThreshold;
    }

    @Override
    public void process(String account, Context context, Iterable<PaymentStats> elements,
                        Collector<AccountWindowAggregate> out) throws Exception {
        PaymentStats stats = elements.iterator().next();

        // Per-window state lives until the window is purged (window end + allowed lateness).
        ValueState<Boolean> fired = context.windowState().getState(FIRED);
        boolean lateUpdate = Boolean.TRUE.equals(fired.value());
        fired.update(true);

        out.collect(new AccountWindowAggregate(
                account,
                stats.count,
                stats.total,
                stats.max,
                context.window().getStart(),
                context.window().getEnd(),
                stats.total.compareTo(alertThreshold) >= 0,
                lateUpdate));
    }

    @Override
    public void clear(Context context) throws Exception {
        context.windowState().getState(FIRED).clear();
    }
}
