package com.cloudnative.ms_audit.model;

import java.math.BigDecimal;
import java.time.Instant;
import jakarta.persistence.*;
import lombok.Data;
import lombok.NoArgsConstructor;

// One row per orders.events record: the order's state after each change.
@Entity
@Data
@NoArgsConstructor
@Table(name = "order_history")
public class OrderHistory {
    // The producer's event id: redelivered records are recognised and skipped.
    @Id
    @Column(length = 36)
    private String eventId;
    @Column(nullable = false)
    private Long orderId;
    @Column(nullable = false, length = 50)
    private String eventType;
    @Column(length = 30)
    private String status;
    @Column(precision = 19, scale = 2)
    private BigDecimal totalAmount;
    @Column(nullable = false)
    private Instant occurredAt;
}
