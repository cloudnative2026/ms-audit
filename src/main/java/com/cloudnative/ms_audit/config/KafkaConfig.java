package com.cloudnative.ms_audit.config;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.RetryListener;
import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;
import org.springframework.util.backoff.FixedBackOff;
import tools.jackson.core.JacksonException;

@Configuration
public class KafkaConfig {
    private static final Logger log = LoggerFactory.getLogger(KafkaConfig.class);
    public static final String SOURCE_TOPIC = "audit.timeline";
    public static final String ORDERS_TOPIC = "orders.events";
    public static final String DEAD_LETTER_TOPIC = SOURCE_TOPIC + ".ms-audit.DLT";
    public static final String ORDERS_DEAD_LETTER_TOPIC = ORDERS_TOPIC + ".ms-audit.DLT";

    // Failed records of any consumed topic go to <topic>.ms-audit.DLT.
    public static String deadLetterTopic(String topic) {
        return topic + ".ms-audit.DLT";
    }

    @Bean
    public NewTopic deadLetterTopic() {
        return dltTopic(DEAD_LETTER_TOPIC);
    }

    @Bean
    public NewTopic ordersDeadLetterTopic() {
        return dltTopic(ORDERS_DEAD_LETTER_TOPIC);
    }

    // 3 replicas with min.insync=2: the DLT survives one broker down without losing acks=all writes.
    private static NewTopic dltTopic(String name) {
        return TopicBuilder.name(name).partitions(3).replicas(3)
                .config(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "2")
                .config(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE)
                .config(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(Duration.ofDays(14).toMillis()))
                .build();
    }

    // 3 retries one second apart, then the original record goes to its DLT with the error
    // headers (exception, stack trace, original topic/partition/offset/timestamp, consumer group).
    // Malformed messages will never succeed, so they skip the retries.
    @Bean
    public DefaultErrorHandler kafkaErrorHandler(KafkaProperties properties) {
        var recoverer = new DeadLetterPublishingRecoverer(deadLetterTemplate(properties),
                (record, exception) -> new TopicPartition(deadLetterTopic(record.topic()), record.partition()));
        var handler = new DefaultErrorHandler(recoverer, new FixedBackOff(1000L, 3));
        handler.addNotRetryableExceptions(JacksonException.class, IllegalArgumentException.class);
        handler.setRetryListeners(new RetryListener() {
            @Override
            public void failedDelivery(ConsumerRecord<?, ?> record, Exception ex, int deliveryAttempt) {
                log.warn("Reintento {} de {}-{}@{} (clave {}): {}", deliveryAttempt, record.topic(),
                        record.partition(), record.offset(), record.key(), cause(ex));
            }

            @Override
            public void recovered(ConsumerRecord<?, ?> record, Exception ex) {
                log.error("Enviado a {}: {}-{}@{} (clave {}) por {}", deadLetterTopic(record.topic()), record.topic(),
                        record.partition(), record.offset(), record.key(), cause(ex));
            }

            @Override
            public void recoveryFailed(ConsumerRecord<?, ?> record, Exception original, Exception failure) {
                log.error("No se pudo enviar {}-{}@{} (clave {}) a {}: {}", record.topic(), record.partition(),
                        record.offset(), record.key(), deadLetterTopic(record.topic()), failure.getMessage(), failure);
            }
        });
        return handler;
    }

    // The container wraps listener errors; the root cause says what was actually wrong.
    private static String cause(Exception ex) {
        return NestedExceptionUtils.getMostSpecificCause(ex).toString();
    }

    // Deserialization failures reach the recoverer as the original raw bytes; processing failures
    // as the deserialized DTO. Boot's producer properties apply (acks=all, idempotence).
    private static KafkaTemplate<String, Object> deadLetterTemplate(KafkaProperties properties) {
        Map<Class<?>, Serializer<?>> serializers = new LinkedHashMap<>();
        serializers.put(byte[].class, new ByteArraySerializer());
        serializers.put(Object.class, new JacksonJsonSerializer<>());
        return new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(properties.buildProducerProperties(),
                new StringSerializer(), new DelegatingByTypeSerializer(serializers, true)));
    }
}
