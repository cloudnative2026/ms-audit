package com.cloudnative.ms_audit.service;

import com.cloudnative.ms_audit.config.KafkaConfig;
import com.cloudnative.ms_audit.dto.AuditEntryMessage;
import com.cloudnative.ms_audit.dto.OrderEventMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class AuditConsumer {
    private static final Logger log = LoggerFactory.getLogger(AuditConsumer.class);
    private final AuditService service;

    public AuditConsumer(AuditService service) {
        this.service = service;
    }

    // Failures are retried and then sent to the DLT by KafkaConfig's error handler.
    // The JSON value is deserialized into the type given per listener.
    @KafkaListener(topics = KafkaConfig.SOURCE_TOPIC,
            properties = "spring.json.value.default.type=com.cloudnative.ms_audit.dto.AuditEntryMessage")
    public void consume(ConsumerRecord<String, AuditEntryMessage> record) {
        log.info("Procesando {}-{}@{} (clave {})", record.topic(), record.partition(), record.offset(), record.key());
        service.record(record.value());
    }

    // ms-report reads orders.events in its own group, so both services receive every event.
    // Here they build the per-order state history.
    @KafkaListener(topics = KafkaConfig.ORDERS_TOPIC,
            properties = "spring.json.value.default.type=com.cloudnative.ms_audit.dto.OrderEventMessage")
    public void consumeOrderEvent(ConsumerRecord<String, OrderEventMessage> record) {
        log.info("Procesando {}-{}@{} (clave {})", record.topic(), record.partition(), record.offset(), record.key());
        service.recordOrderEvent(record.value());
    }
}
