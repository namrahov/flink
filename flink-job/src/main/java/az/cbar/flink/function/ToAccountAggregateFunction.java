package az.cbar.flink.function;

import az.cbar.flink.model.AccountWindowAggregate;
import az.cbar.flink.model.PaymentStats;

import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.math.BigDecimal;

/** Turns a finished window's stats into the output record and flags it when the total reaches the threshold. */
public class ToAccountAggregateFunction
        extends ProcessWindowFunction<PaymentStats, AccountWindowAggregate, String, TimeWindow> {

    private final BigDecimal alertThreshold;

    public ToAccountAggregateFunction(BigDecimal alertThreshold) {
        this.alertThreshold = alertThreshold;
    }

    @Override
    public void process(String account, Context context, Iterable<PaymentStats> elements,
                        Collector<AccountWindowAggregate> out) {
        PaymentStats stats = elements.iterator().next();
        out.collect(new AccountWindowAggregate(
                account,
                stats.count,
                stats.total,
                stats.max,
                context.window().getStart(),
                context.window().getEnd(),
                stats.total.compareTo(alertThreshold) >= 0));
    }
}
