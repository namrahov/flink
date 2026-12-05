package az.cbar.flinklab.repository;

import az.cbar.flinklab.model.Payment;
import org.springframework.stereotype.Repository;

import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedDeque;

/** In-memory store of the latest too-late payments reported by Flink (newest first). */
@Repository
public class LatePaymentRepository {

    private static final int MAX_KEPT = 200;

    private final Deque<Payment> latest = new ConcurrentLinkedDeque<>();

    public void save(Payment payment) {
        latest.addFirst(payment);
        while (latest.size() > MAX_KEPT) {
            latest.pollLast();
        }
    }

    public List<Payment> findLatest(int limit) {
        return new ArrayList<>(latest).subList(0, Math.min(limit, latest.size()));
    }
}
