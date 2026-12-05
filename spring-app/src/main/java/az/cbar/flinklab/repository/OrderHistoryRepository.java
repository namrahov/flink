package az.cbar.flinklab.repository;

import az.cbar.flinklab.model.OrderHistoryDocument;
import org.springframework.data.domain.Pageable;
import org.springframework.data.mongodb.repository.MongoRepository;
import org.springframework.data.mongodb.repository.Query;

import java.util.List;

public interface OrderHistoryRepository extends MongoRepository<OrderHistoryDocument, Long> {

    @Query("{ 'user.id': ?0 }")
    List<OrderHistoryDocument> findByUserId(Long userId, Pageable pageable);
}
