package org.phoenix.integration;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.phoenix.events.Transaction;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.TestPropertySource;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@EmbeddedKafka(
    partitions = 1,
    topics = {"transactions", "fraud-alerts"},
    brokerProperties = {"listeners=PLAINTEXT://localhost:9094", "port=9094"}
)
@TestPropertySource(properties = {
    "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
    "spring.kafka.streams.bootstrap-servers=${spring.embedded.kafka.brokers}",
    "spring.kafka.streams.application-id=fraud-detection-test",
    "spring.kafka.streams.properties.state.dir=/tmp/kafka-streams-test",
    "spring.kafka.streams.properties.commit.interval.ms=100"
})
class FraudDetectionStreamIntegrationTest {

    @Autowired
    private EmbeddedKafkaBroker embeddedKafkaBroker;

    private Producer<String, String> producer;
    private Consumer<String, String> consumer;
    private final Gson gson = new GsonBuilder().setPrettyPrinting().create();

    @BeforeEach
    void setUp() {
        // Setup producer
        Map<String, Object> producerProps = KafkaTestUtils.producerProps(embeddedKafkaBroker);
        producerProps.put("key.serializer", StringSerializer.class);
        producerProps.put("value.serializer", StringSerializer.class);
        DefaultKafkaProducerFactory<String, String> producerFactory =
            new DefaultKafkaProducerFactory<>(producerProps);
        producer = producerFactory.createProducer();

        // Setup consumer
        Map<String, Object> consumerProps = KafkaTestUtils.consumerProps(
            "test-consumer-group",
            "true",
            embeddedKafkaBroker
        );
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        DefaultKafkaConsumerFactory<String, String> consumerFactory =
            new DefaultKafkaConsumerFactory<>(consumerProps);
        consumer = consumerFactory.createConsumer();
        embeddedKafkaBroker.consumeFromEmbeddedTopics(consumer, "fraud-alerts");
    }

    @AfterEach
    void tearDown() {
        if (producer != null) {
            producer.close();
        }
        if (consumer != null) {
            consumer.close();
        }
    }

    @Test
    void testFraudDetection_shouldDetectFraudulentTransaction() throws Exception {
        // Given: A transaction with amount > 10000 (fraudulent)
        Transaction fraudTransaction = new Transaction(
            "txn-fraud-001",
            "USER_123",
            15000.0,
            LocalDateTime.now().toString()
        );

        String fraudTxnJson = gson.toJson(fraudTransaction);

        // When: Send the transaction to the transactions topic
        producer.send(new ProducerRecord<>("transactions", fraudTransaction.transactionId(), fraudTxnJson));
        producer.flush();

        // Then: Verify fraud alert is sent to fraud-alerts topic
        ConsumerRecord<String, String> fraudAlert = KafkaTestUtils.getSingleRecord(
            consumer,
            "fraud-alerts",
            Duration.ofSeconds(10)
        );

        assertThat(fraudAlert).isNotNull();
        assertThat(fraudAlert.key()).isEqualTo("txn-fraud-001");

        Transaction alertTransaction = gson.fromJson(fraudAlert.value(), Transaction.class);
        assertThat(alertTransaction.transactionId()).isEqualTo("txn-fraud-001");
        assertThat(alertTransaction.amount()).isEqualTo(15000.0);
    }

    @Test
    void testFraudDetection_shouldNotDetectNormalTransaction() throws Exception {
        // Given: A transaction with amount <= 10000 (normal)
        Transaction normalTransaction = new Transaction(
            "txn-normal-001",
            "USER_456",
            5000.0,
            LocalDateTime.now().toString()
        );

        String normalTxnJson = gson.toJson(normalTransaction);

        // When: Send the transaction to the transactions topic
        producer.send(new ProducerRecord<>("transactions", normalTransaction.transactionId(), normalTxnJson));
        producer.flush();

        // Then: Verify no fraud alert is sent (poll with timeout)
        var records = consumer.poll(Duration.ofSeconds(3));

        assertThat(records.isEmpty()).isTrue();
    }

    @Test
    void testFraudDetection_shouldFilterMultipleTransactions() throws Exception {
        // Given: Multiple transactions with varying amounts
        List<Transaction> transactions = List.of(
            new Transaction("txn-001", "USER_1", 5000.0, LocalDateTime.now().toString()),   // Normal
            new Transaction("txn-002", "USER_2", 15000.0, LocalDateTime.now().toString()),  // Fraud
            new Transaction("txn-003", "USER_3", 8000.0, LocalDateTime.now().toString()),   // Normal
            new Transaction("txn-004", "USER_4", 20000.0, LocalDateTime.now().toString()),  // Fraud
            new Transaction("txn-005", "USER_5", 10000.0, LocalDateTime.now().toString())   // Normal (boundary)
        );

        // When: Send all transactions
        for (Transaction txn : transactions) {
            String txnJson = gson.toJson(txn);
            producer.send(new ProducerRecord<>("transactions", txn.transactionId(), txnJson));
        }
        producer.flush();

        // Then: Verify only fraudulent transactions (amount > 10000) are detected
        List<String> fraudTransactionIds = new ArrayList<>();
        long startTime = System.currentTimeMillis();
        long timeout = 10000; // 10 seconds

        while (fraudTransactionIds.size() < 2 && (System.currentTimeMillis() - startTime) < timeout) {
            var records = consumer.poll(Duration.ofMillis(100));
            for (ConsumerRecord<String, String> record : records) {
                fraudTransactionIds.add(record.key());
            }
        }

        assertThat(fraudTransactionIds).hasSize(2);
        assertThat(fraudTransactionIds).containsExactlyInAnyOrder("txn-002", "txn-004");
    }

    @Test
    void testFraudDetection_boundaryConditions() throws Exception {
        // Given: Transactions at boundary values
        List<Transaction> transactions = List.of(
            new Transaction("txn-b1", "USER_B1", 10000.0, LocalDateTime.now().toString()),   // Exactly 10000 - Normal
            new Transaction("txn-b2", "USER_B2", 10000.01, LocalDateTime.now().toString()),  // Just above 10000 - Fraud
            new Transaction("txn-b3", "USER_B3", 9999.99, LocalDateTime.now().toString())    // Just below 10000 - Normal
        );

        // When: Send all transactions
        for (Transaction txn : transactions) {
            String txnJson = gson.toJson(txn);
            producer.send(new ProducerRecord<>("transactions", txn.transactionId(), txnJson));
        }
        producer.flush();

        // Then: Verify only txn-b2 is detected as fraud
        List<String> fraudTransactionIds = new ArrayList<>();
        long startTime = System.currentTimeMillis();
        long timeout = 10000; // 10 seconds

        while ((System.currentTimeMillis() - startTime) < timeout) {
            var records = consumer.poll(Duration.ofMillis(100));
            for (ConsumerRecord<String, String> record : records) {
                fraudTransactionIds.add(record.key());
            }
            if (fraudTransactionIds.size() >= 1) {
                break;
            }
        }

        assertThat(fraudTransactionIds).hasSize(1);
        assertThat(fraudTransactionIds).contains("txn-b2");
    }

    @Test
    void testFraudDetection_invalidJsonHandling() throws Exception {
        // Given: An invalid JSON message
        String invalidJson = "{ invalid json }";

        // When: Send the invalid message
        producer.send(new ProducerRecord<>("transactions", "txn-invalid", invalidJson));
        producer.flush();

        // Then: Verify no fraud alert is sent (error is handled gracefully)
        var records = consumer.poll(Duration.ofSeconds(3));

        assertThat(records.isEmpty()).isTrue();
    }
}
