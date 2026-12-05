package az.cbar.flink.function;

import az.cbar.flink.model.PaymentEvent;

import org.apache.flink.api.common.functions.MapFunction;

/**
 * Load-test helper: burns {@code micros} of CPU per payment and passes it on unchanged, to make the job as
 * CPU-heavy as real enrichment logic would be. Only added to the pipeline when --simulated-work-micros &gt; 0.
 */
public class SimulatedWorkFunction implements MapFunction<PaymentEvent, PaymentEvent> {

    private final long micros;

    public SimulatedWorkFunction(long micros) {
        this.micros = micros;
    }

    @Override
    public PaymentEvent map(PaymentEvent payment) {
        long end = System.nanoTime() + micros * 1_000;
        while (System.nanoTime() < end) {
            Thread.onSpinWait();
        }
        return payment;
    }
}
