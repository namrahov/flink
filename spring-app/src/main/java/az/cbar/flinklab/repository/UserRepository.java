package az.cbar.flinklab.repository;

import az.cbar.flinklab.model.User;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Slice;
import org.springframework.data.jpa.repository.JpaRepository;

import java.time.Instant;

public interface UserRepository extends JpaRepository<User, Long> {

    /** Users changed in (from, to], one batch at a time. */
    Slice<User> findByUpdatedAtGreaterThanAndUpdatedAtLessThanEqual(Instant from, Instant to, Pageable pageable);
}
