package com.cloudnative.ms_audit;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.stream.StreamSupport;
import com.cloudnative.ms_audit.config.KafkaConfig;
import com.cloudnative.ms_audit.repository.AuditEventRepository;
import com.cloudnative.ms_audit.repository.OrderHistoryRepository;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.ActiveProfiles;
import static org.assertj.core.api.Assertions.assertThat;

// A 3-broker embedded KRaft cluster crashes on Kafka 4.2.1 (raft UpdateVoter error), so the test runs one
// broker: the declared 3-replica DLTs are not auto-created; the embedded broker creates them with 1 replica.
@SpringBootTest(properties = {"spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
    "spring.datasource.url=jdbc:h2:mem:audit-kafka;MODE=MySQL;DB_CLOSE_DELAY=-1",
    "spring.kafka.admin.auto-create=false"})
@EmbeddedKafka(partitions = 3, topics = {KafkaConfig.SOURCE_TOPIC, KafkaConfig.ORDERS_TOPIC,
    KafkaConfig.DEAD_LETTER_TOPIC, KafkaConfig.ORDERS_DEAD_LETTER_TOPIC})
@ActiveProfiles("test")
class AuditKafkaTests {
    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired AuditEventRepository events;
    @Autowired OrderHistoryRepository history;
    @Autowired EmbeddedKafkaBroker broker;
    @Autowired List<NewTopic> topics;

    Consumer<String, String> dltReader(String topic) {
        Map<String, Object> props = KafkaTestUtils.consumerProps(broker, "dlt-reader-" + topic, false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        var consumer = new DefaultKafkaConsumerFactory<>(props, new StringDeserializer(), new StringDeserializer())
                .createConsumer();
        consumer.subscribe(List.of(topic));
        return consumer;
    }

    @Test void deadLetterTopicsAreDeclaredWithThreeReplicas() {
        assertThat(topics).extracting(NewTopic::name)
            .containsExactlyInAnyOrder(KafkaConfig.DEAD_LETTER_TOPIC, KafkaConfig.ORDERS_DEAD_LETTER_TOPIC);
        assertThat(topics).allSatisfy(t -> {
            assertThat(t.replicationFactor()).isEqualTo((short) 3);
            assertThat(t.configs()).containsEntry(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "2");
        });
    }

    @Test void validRecordsArePersistedAndMalformedOnesGoToTheDeadLetterTopic() throws Exception {
        kafka.send(KafkaConfig.SOURCE_TOPIC, "k1", """
            {"eventId":"k1","eventType":"OrderCreated","entityType":"ORDER","entityId":"7",
             "actorSubject":"sub","actorName":"Ana","actorRoles":["Admin"],"occurredAt":"2026-11-01T10:00:00Z",
             "sourceIp":"10.0.0.1","userAgent":"JUnit","sourceService":"ms-orders","detail":"Pedido creado"}
            """).get();
        long deadline = System.currentTimeMillis() + 15_000;
        while (!events.existsById("k1") && System.currentTimeMillis() < deadline) Thread.sleep(100);
        assertThat(events.findById("k1")).hasValueSatisfying(e -> assertThat(e.getEntityId()).isEqualTo("7"));

        kafka.send(KafkaConfig.SOURCE_TOPIC, "bad", "{not json").get();
        try (var consumer = dltReader(KafkaConfig.DEAD_LETTER_TOPIC)) {
            var record = KafkaTestUtils.getSingleRecord(consumer, KafkaConfig.DEAD_LETTER_TOPIC, Duration.ofSeconds(15));
            assertThat(record.value()).isEqualTo("{not json");
            assertThat(record.headers().lastHeader("kafka_dlt-exception-stacktrace")).isNotNull();
            assertThat(new String(record.headers().lastHeader("kafka_dlt-original-consumer-group").value())).isEqualTo("ms-audit");
        }
    }

    @Test void orderEventsBuildTheHistoryAndFailuresGoToTheirOwnDeadLetterTopic() throws Exception {
        kafka.send(KafkaConfig.ORDERS_TOPIC, "7", """
            {"eventId":"o1","type":"OrderCreated","occurredAt":"2026-11-01T10:00:00Z","orderId":7,"customerId":3,
             "status":"CREADO","totalAmount":15990.50,"items":[{"productId":1,"quantity":2,"unitPrice":7995.25}],
             "createdAt":"2026-11-01T10:00:00Z"}
            """).get();
        long deadline = System.currentTimeMillis() + 15_000;
        while (!history.existsById("o1") && System.currentTimeMillis() < deadline) Thread.sleep(100);
        assertThat(history.findById("o1")).hasValueSatisfying(h -> {
            assertThat(h.getOrderId()).isEqualTo(7L);
            assertThat(h.getStatus()).isEqualTo("CREADO");
            assertThat(h.getTotalAmount()).isEqualByComparingTo("15990.50");
        });

        // Malformed JSON keeps its raw bytes; a valid but incomplete event is published as JSON.
        kafka.send(KafkaConfig.ORDERS_TOPIC, "bad", "{not json").get();
        kafka.send(KafkaConfig.ORDERS_TOPIC, "8", """
            {"eventId":"o2","type":"OrderCreated","occurredAt":"2026-11-01T10:00:00Z"}
            """).get();
        try (var consumer = dltReader(KafkaConfig.ORDERS_DEAD_LETTER_TOPIC)) {
            var records = StreamSupport.stream(
                    KafkaTestUtils.getRecords(consumer, Duration.ofSeconds(15), 2).spliterator(), false).toList();
            assertThat(records).extracting(ConsumerRecord::key).containsExactlyInAnyOrder("bad", "8");
            assertThat(records).filteredOn(r -> r.key().equals("bad")).singleElement()
                .satisfies(r -> assertThat(r.value()).isEqualTo("{not json"));
            assertThat(records).filteredOn(r -> r.key().equals("8")).singleElement()
                .satisfies(r -> assertThat(r.value()).contains("\"eventId\":\"o2\"").contains("\"orderId\":null"));
            assertThat(records).allSatisfy(r -> assertThat(
                new String(r.headers().lastHeader("kafka_dlt-original-consumer-group").value())).isEqualTo("ms-audit"));
        }
        assertThat(history.existsById("o2")).isFalse();
    }
}
