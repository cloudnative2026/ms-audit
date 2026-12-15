package com.cloudnative.ms_audit.repository;

import java.util.List;
import com.cloudnative.ms_audit.model.OrderHistory;
import org.springframework.data.jpa.repository.JpaRepository;

public interface OrderHistoryRepository extends JpaRepository<OrderHistory, String> {
    List<OrderHistory> findByOrderIdOrderByOccurredAtAsc(Long orderId);
}
