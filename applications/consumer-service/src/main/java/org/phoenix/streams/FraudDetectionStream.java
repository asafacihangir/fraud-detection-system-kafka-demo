package org.phoenix.streams;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.KStream;
import org.phoenix.events.Transaction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;

@Configuration
@EnableKafkaStreams
public class FraudDetectionStream {

  private Logger log = LoggerFactory.getLogger(FraudDetectionStream.class);

  private final Gson gson = new GsonBuilder().setPrettyPrinting().create();


  @Bean
  public KStream<String, String> fraudDetectStream(StreamsBuilder builder) {

    KStream<String, String> transactionsStream = builder
        .stream("transactions");

    KStream<String, String> fraudTransactionStream = transactionsStream
        .filter((key, value) -> isSuspicious(value))
        .peek((key, value) -> {
          log.warn("⚠️ FRAUD ALERT - transactionId={} , value={}", key, value);
        });

    fraudTransactionStream.to("fraud-alerts");

    return transactionsStream;

  }


  private boolean isSuspicious(String value) {
    try {
      Transaction transaction = gson.fromJson(value, Transaction.class);
      return transaction.amount() > 10000;
    } catch (Exception e) {
      return false;
    }
  }
}
