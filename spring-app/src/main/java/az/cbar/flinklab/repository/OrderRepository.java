package az.cbar.flinklab.repository;

import az.cbar.flinklab.model.Order;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Slice;
import org.springframework.data.jpa.repository.JpaRepository;

import java.time.Instant;

public interface OrderRepository extends JpaRepository<Order, Long> {

    /** Orders changed in (from, to], one batch at a time. */
    Slice<Order> findByUpdatedAtGreaterThanAndUpdatedAtLessThanEqual(Instant from, Instant to, Pageable pageable);
}
