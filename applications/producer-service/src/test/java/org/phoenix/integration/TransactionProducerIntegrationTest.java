package org.phoenix.integration;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.phoenix.events.Transaction;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.TestPropertySource;

import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@EmbeddedKafka(
    partitions = 1,
    topics = {"transactions"},
    brokerProperties = {"listeners=PLAINTEXT://localhost:9093", "port=9093"}
)
@TestPropertySource(properties = {
    "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
    "spring.kafka.producer.bootstrap-servers=${spring.embedded.kafka.brokers}"
})
class TransactionProducerIntegrationTest {

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafkaBroker;

    private Consumer<String, String> consumer;
    private final Gson gson = new GsonBuilder().setPrettyPrinting().create();

    @BeforeEach
    void setUp() {
        Map<String, Object> consumerProps = KafkaTestUtils.consumerProps(
            "test-group",
            "true",
            embeddedKafkaBroker
        );
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        DefaultKafkaConsumerFactory<String, String> consumerFactory =
            new DefaultKafkaConsumerFactory<>(consumerProps);
        consumer = consumerFactory.createConsumer();
        embeddedKafkaBroker.consumeFromAllEmbeddedTopics(consumer);
    }

    @AfterEach
    void tearDown() {
        if (consumer != null) {
            consumer.close();
        }
    }

    @Test
    void testSendTransaction_shouldPublishMessagesToKafka() {
        // When: Call the transaction endpoint
        ResponseEntity<String> response = restTemplate.exchange(
            "/api/transactions",
            HttpMethod.POST,
            null,
            String.class
        );

        // Then: Verify HTTP response
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getBody()).contains("Transaction sent to Kafka");

        // And: Verify messages are published to Kafka
        ConsumerRecord<String, String> firstRecord = KafkaTestUtils.getSingleRecord(
            consumer,
            "transactions",
            Duration.ofSeconds(10)
        );

        assertThat(firstRecord).isNotNull();
        assertThat(firstRecord.key()).startsWith("txn-");
        assertThat(firstRecord.value()).isNotNull();

        // Verify the message content
        Transaction transaction = gson.fromJson(firstRecord.value(), Transaction.class);
        assertThat(transaction.transactionId()).startsWith("txn-");
        assertThat(transaction.userId()).startsWith("USER_");
        assertThat(transaction.amount()).isBetween(8000.0, 11000.0);
        assertThat(transaction.timestamp()).isNotNull();
    }

    @Test
    void testSendTransaction_shouldPublish50Transactions() throws Exception {
        // When: Call the transaction endpoint
        ResponseEntity<String> response = restTemplate.exchange(
            "/api/transactions",
            HttpMethod.POST,
            null,
            String.class
        );

        // Then: Verify response is successful
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);

        // And: Verify all 50 messages are published
        int messageCount = 0;
        long startTime = System.currentTimeMillis();
        long timeout = 10000; // 10 seconds

        while (messageCount < 50 && (System.currentTimeMillis() - startTime) < timeout) {
            var records = consumer.poll(Duration.ofMillis(100));
            for (ConsumerRecord<String, String> record : records) {
                messageCount++;

                // Verify each transaction structure
                Transaction transaction = gson.fromJson(record.value(), Transaction.class);
                assertThat(transaction.transactionId()).isNotNull();
                assertThat(transaction.userId()).isNotNull();
                assertThat(transaction.amount()).isPositive();
            }
        }

        assertThat(messageCount).isEqualTo(50);
    }

    @Test
    void testSendTransaction_shouldHaveCorrectMessageFormat() {
        // When: Call the transaction endpoint
        restTemplate.exchange(
            "/api/transactions",
            HttpMethod.POST,
            null,
            String.class
        );

        // Then: Get a message and verify its format
        ConsumerRecord<String, String> record = KafkaTestUtils.getSingleRecord(
            consumer,
            "transactions",
            Duration.ofSeconds(10)
        );

        // Verify JSON structure
        Transaction transaction = gson.fromJson(record.value(), Transaction.class);
        assertThat(transaction).isNotNull();
        assertThat(transaction.transactionId()).matches("txn-\\d+-\\d+");
        assertThat(transaction.userId()).matches("USER_\\d+");
        assertThat(transaction.amount()).isBetween(8000.0, 11000.0);
        assertThat(transaction.timestamp()).isNotBlank();
    }
}
