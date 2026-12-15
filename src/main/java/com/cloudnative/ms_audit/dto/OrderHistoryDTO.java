package com.cloudnative.ms_audit.dto;

import java.math.BigDecimal;
import java.time.Instant;

public record OrderHistoryDTO(String eventId, String type, String status, BigDecimal totalAmount, Instant occurredAt) {}
