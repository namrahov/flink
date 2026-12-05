package az.cbar.flink.function;

import az.cbar.flink.model.PaymentEvent;
import az.cbar.flink.model.PaymentStats;

import org.apache.flink.api.common.functions.AggregateFunction;

/** Adds each payment of a window to the account's count / total / max. */
public class PaymentStatsAggregator implements AggregateFunction<PaymentEvent, PaymentStats, PaymentStats> {

    @Override
    public PaymentStats createAccumulator() {
        return new PaymentStats();
    }

    @Override
    public PaymentStats add(PaymentEvent event, PaymentStats stats) {
        stats.count++;
        stats.total = stats.total.add(event.amount());
        stats.max = stats.max.max(event.amount());
        return stats;
    }

    @Override
    public PaymentStats getResult(PaymentStats stats) {
        return stats;
    }

    @Override
    public PaymentStats merge(PaymentStats a, PaymentStats b) {
        a.count += b.count;
        a.total = a.total.add(b.total);
        a.max = a.max.max(b.max);
        return a;
    }
}
