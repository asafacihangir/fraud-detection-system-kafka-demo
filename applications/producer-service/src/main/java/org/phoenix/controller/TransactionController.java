package org.phoenix.controller;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import org.phoenix.events.Transaction;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.LocalDateTime;
import java.util.Random;

@RestController
@RequestMapping("/api/transactions")
public class TransactionController {

  private final KafkaTemplate<String, String> kafkaTemplate;
  private final Gson gson;

  public TransactionController(KafkaTemplate<String, String> kafkaTemplate, Gson gson) {
    this.kafkaTemplate = kafkaTemplate;
    this.gson = new GsonBuilder().setPrettyPrinting().create();
  }

  @PostMapping
  public String sendTransaction() throws Exception {

    for (int i = 0; i < 50; i++) {
      String transactionId = "txn-" + System.currentTimeMillis() + "-" + i;
      double amount = 8000 + new Random().nextDouble() * (11000 - 8000);

      Transaction txn = new Transaction(
          transactionId,
          "USER_" + i,
          amount, LocalDateTime.now().toString());

      String txnJson = gson.toJson(txn);
      kafkaTemplate.send("transactions", transactionId, txnJson);
    }

    return "✅ Transaction sent to Kafka!";
  }
}
