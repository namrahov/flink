package az.cbar.flink.job;

import az.cbar.flink.config.PaymentAggregationConfig;
import az.cbar.flink.model.AccountWindowAggregate;
import az.cbar.flink.model.PaymentEvent;

import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.CloseableIterator;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Runs the real windowing logic on a local Flink with payments whose timestamps we choose:
 * window 10 s, max out-of-orderness 5 s, allowed lateness 10 s.
 */
class PaymentAggregationEventTimeTest {

    private static final PaymentAggregationConfig CONFIG = new PaymentAggregationConfig(
            "payments", "payment-aggregates", "payments-late", "test",
            10, 5, 10, 5, new BigDecimal("1000"), 10, 128);

    @Test
    void onTimeOutOfOrderLateAndTooLatePayments() throws Exception {
        List<PaymentEvent> input = List.of(
                payment("A", 100, 1),    // window [0,10)
                payment("A", 200, 3),
                payment("A", 50, 2),     // out of order by 1 s (< 5 s): still on time
                payment("B", 1, 16),     // watermark -> 11: window [0,10) of A fires (3 payments, 350)
                payment("A", 1000, 5),   // late, but 11 < 10 + 10 allowed lateness: A's window fires again
                payment("B", 1, 40),     // watermark -> 35: A's window [0,10) is now final and removed
                payment("A", 7, 4));     // too late -> side output, not counted

        List<String> output = run(input);

        assertEquals(List.of(
                "A [0,10) count=3 total=350 lateUpdate=false",
                "A [0,10) count=4 total=1350 lateUpdate=true",
                "LATE A 7"), output.stream().filter(line -> line.contains("A")).toList());
    }

    private static List<String> run(List<PaymentEvent> input) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(1);

        DataStream<PaymentEvent> payments = env.fromData(input)
                .assignTimestampsAndWatermarks(perEventWatermarks());

        SingleOutputStreamOperator<AccountWindowAggregate> aggregates = PaymentAggregationJob.aggregate(payments, CONFIG);

        DataStream<String> results = aggregates
                .map(a -> a.account() + " [" + a.windowStart() / 1000 + "," + a.windowEnd() / 1000 + ") count="
                        + a.paymentCount() + " total=" + a.totalAmount().stripTrailingZeros().toPlainString()
                        + " lateUpdate=" + a.lateUpdate())
                .union(aggregates.getSideOutput(PaymentAggregationJob.TOO_LATE)
                        .map(p -> "LATE " + p.fromAccount() + " " + p.amount().stripTrailingZeros().toPlainString()));

        List<String> output = new ArrayList<>();
        try (CloseableIterator<String> it = results.executeAndCollect()) {
            it.forEachRemaining(output::add);
        }
        return output;
    }

    /**
     * Same rule as the job (newest timestamp - 5 s), but the watermark is emitted after every payment instead of
     * every 200 ms, so the test does not depend on timing.
     */
    private static WatermarkStrategy<PaymentEvent> perEventWatermarks() {
        return WatermarkStrategy.<PaymentEvent>forGenerator(context -> new WatermarkGenerator<>() {
                    private long maxTimestamp = Long.MIN_VALUE + 5_001;

                    @Override
                    public void onEvent(PaymentEvent event, long timestamp, WatermarkOutput output) {
                        maxTimestamp = Math.max(maxTimestamp, timestamp);
                        output.emitWatermark(new Watermark(maxTimestamp - 5_000 - 1));
                    }

                    @Override
                    public void onPeriodicEmit(WatermarkOutput output) {
                    }
                })
                .withTimestampAssigner((payment, ignored) -> payment.timestamp());
    }

    private static PaymentEvent payment(String account, long amount, long second) {
        return new PaymentEvent("p-" + account + "-" + second, account, "X", BigDecimal.valueOf(amount), "AZN",
                second * 1000);
    }
}
