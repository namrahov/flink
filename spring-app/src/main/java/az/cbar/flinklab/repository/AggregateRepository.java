package az.cbar.flinklab.repository;

import az.cbar.flinklab.model.AccountAggregate;
import org.springframework.stereotype.Repository;

import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedDeque;

/** In-memory store of the latest Flink aggregates (newest first). Lost on restart; no database in this lab. */
@Repository
public class AggregateRepository {

    private static final int MAX_KEPT = 500;

    private final Deque<AccountAggregate> latest = new ConcurrentLinkedDeque<>();

    public void save(AccountAggregate aggregate) {
        latest.addFirst(aggregate);
        while (latest.size() > MAX_KEPT) {
            latest.pollLast();
        }
    }

    public List<AccountAggregate> findLatest(int limit, boolean suspiciousOnly) {
        List<AccountAggregate> result = new ArrayList<>();
        for (AccountAggregate aggregate : latest) {
            if (result.size() >= limit) {
                break;
            }
            if (!suspiciousOnly || aggregate.suspicious()) {
                result.add(aggregate);
            }
        }
        return result;
    }
}
