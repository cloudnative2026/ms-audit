package com.cloudnative.ms_audit.dto;

import java.math.BigDecimal;
import java.time.Instant;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

// Record published by ms-orders to orders.events (only the fields the order history needs).
@JsonIgnoreProperties(ignoreUnknown = true)
public record OrderEventMessage(String eventId, String type, Instant occurredAt, Long orderId, String status,
        BigDecimal totalAmount) {}
