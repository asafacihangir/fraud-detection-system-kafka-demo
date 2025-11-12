# Fraud Detection System

Real-time fraud detection system using Apache Kafka Streams. The system monitors transaction streams and identifies suspicious activities based on configurable rules.

## Architecture

This project consists of two microservices that communicate via Apache Kafka:

```
┌─────────────────┐      ┌──────────────┐      ┌─────────────────┐
│  Producer       │─────▶│    Kafka     │─────▶│   Consumer      │
│  Service        │      │  (Streams)   │      │   Service       │
│  (Port: 9191)   │      │              │      │   (Port: 9090)  │
└─────────────────┘      └──────────────┘      └─────────────────┘
       │                        │                       │
       │                        │                       │
       ▼                        ▼                       ▼
  Generates 50           Topic: transactions     Kafka Streams
  transactions           Topic: fraud-alerts     Fraud Detection
  ($8K - $11K)                                   (Amount > $10K)
```

### Services

1. **Producer Service** - Generates and publishes transaction events to Kafka
2. **Consumer Service** - Processes transactions using Kafka Streams and detects fraud

## Project Structure

```
fraud-detection-system/
├── applications/
│   ├── producer-service/          # Transaction generator service
│   │   ├── src/main/java/org/phoenix/
│   │   │   ├── controller/        # REST API endpoints
│   │   │   ├── config/            # Kafka configuration
│   │   │   ├── events/            # Transaction model
│   │   │   └── FraudDetectionSystemProducerApplication.java
│   │   └── pom.xml
│   │
│   └── consumer-service/          # Fraud detection service
│       ├── src/main/java/org/phoenix/
│       │   ├── streams/           # Kafka Streams processing
│       │   ├── events/            # Transaction model
│       │   └── FraudDetectionSystemConsumerApplication.java
│       └── pom.xml
│
└── deployment/
    └── docker/
        └── kafka.yml              # Kafka, Zookeeper, Kafka UI
```

## Prerequisites

- Java 21
- Maven 3.x
- Docker & Docker Compose

## Quick Start

### 1. Start Kafka Infrastructure

```bash
cd deployment/docker
docker-compose -f kafka.yml up -d
```

This starts:
- **Zookeeper** on port `2181`
- **Kafka** on port `9092`
- **Kafka UI** on port `8080` → http://localhost:8080

### 2. Start Consumer Service (Fraud Detector)

```bash
cd applications/consumer-service
mvn clean install
mvn spring-boot:run
```

Consumer runs on **port 9090** and processes transactions from the `transactions` topic.

### 3. Start Producer Service (Transaction Generator)

```bash
cd applications/producer-service
mvn clean install
mvn spring-boot:run
```

Producer runs on **port 9191** and provides REST API to generate transactions.

### 4. Generate Transactions

Send a POST request to generate 50 transactions:

```bash
curl -X POST http://localhost:9191/api/transactions
```

### 5. Monitor Fraud Alerts

Check the consumer service logs for fraud alerts:

```
⚠️ FRAUD ALERT - transactionId=txn-1699876543210-0, value={"transactionId":"txn-...","userId":"USER_0","amount":10250.50,"timestamp":"..."}
```

Or view topics in Kafka UI at http://localhost:8080:
- `transactions` - All transactions
- `fraud-alerts` - Suspicious transactions (amount > $10,000)

## Fraud Detection Rules

Current detection logic (configurable in `FraudDetectionStream.java:42-49`):

- **Suspicious**: Transaction amount > $10,000
- **Action**: Log alert and send to `fraud-alerts` topic

## Kafka Topics

| Topic | Description | Producer | Consumer |
|-------|-------------|----------|----------|
| `transactions` | All transaction events | Producer Service | Consumer Service |
| `fraud-alerts` | Detected fraudulent transactions | Consumer Service | - |

## Service Ports

| Service | Port | URL |
|---------|------|-----|
| Producer Service | 9191 | http://localhost:9191 |
| Consumer Service | 9090 | http://localhost:9090 |
| Kafka | 9092 | localhost:9092 |
| Kafka UI | 8080 | http://localhost:8080 |
| Zookeeper | 2181 | localhost:2181 |

## API Documentation

### Producer Service API

**POST** `/api/transactions`

Generates 50 random transactions with amounts between $8,000 and $11,000.

**Response:**
```
✅ Transaction sent to Kafka!
```

**Transaction Format:**
```json
{
  "transactionId": "txn-1699876543210-0",
  "userId": "USER_0",
  "amount": 9250.50,
  "timestamp": "2024-11-12T10:30:00"
}
```

## Configuration

### Producer Service (`applications/producer-service/src/main/resources/application.yml`)

```yaml
server:
  port: 9191

spring:
  kafka:
    bootstrap-servers: localhost:9092
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.apache.kafka.common.serialization.StringSerializer
```

### Consumer Service (`applications/consumer-service/src/main/resources/application.yml`)

```yaml
server:
  port: 9090

spring:
  kafka:
    bootstrap-servers: localhost:9092
    streams:
      application-id: fraud-detection-streams
      properties:
        default.key.serde: org.apache.kafka.common.serialization.Serdes$StringSerde
        default.value.serde: org.apache.kafka.common.serialization.Serdes$StringSerde
```

## Technology Stack

- **Spring Boot 3.5.7** - Application framework
- **Apache Kafka** - Message broker
- **Kafka Streams** - Stream processing
- **Gson** - JSON serialization
- **Docker** - Container orchestration

## Monitoring & Debugging

### View Messages in Kafka UI

1. Open http://localhost:8080
2. Select cluster `local`
3. Navigate to **Topics**
4. Select `transactions` or `fraud-alerts`
5. View messages, offsets, and partitions

### Check Service Health

```bash
# Producer Service
curl http://localhost:9191/actuator/health

# Consumer Service
curl http://localhost:9090/actuator/health
```

### View Docker Containers

```bash
docker ps
```

### Check Kafka Logs

```bash
docker logs kafka
docker logs zookeeper
docker logs kafka-ui
```

## Troubleshooting

### Kafka Connection Failed

- Verify Docker containers are running: `docker ps`
- Check Kafka is accessible: `nc -zv localhost 9092`
- Review Kafka logs: `docker logs kafka`

### Consumer Not Processing Messages

- Ensure consumer started AFTER Kafka is ready
- Check consumer logs for errors
- Verify topic exists in Kafka UI
- Check consumer group status in Kafka UI

### Port Already in Use

```bash
# Find process using port
lsof -i :9191  # Producer
lsof -i :9090  # Consumer
lsof -i :9092  # Kafka

# Kill process
kill -9 <PID>
```

## Development

### Modifying Fraud Detection Rules

Edit `applications/consumer-service/src/main/java/org/phoenix/streams/FraudDetectionStream.java:42-49`:

```java
private boolean isSuspicious(String value) {
    try {
        Transaction transaction = gson.fromJson(value, Transaction.class);
        // Add your custom fraud detection logic here
        return transaction.amount() > 10000;
    } catch (Exception e) {
        return false;
    }
}
```

### Building JARs

```bash
# Build both services
mvn clean package -f applications/producer-service/pom.xml
mvn clean package -f applications/consumer-service/pom.xml

# Run JARs
java -jar applications/producer-service/target/fraud-detection-system-producer-1.0.jar
java -jar applications/consumer-service/target/fraud-detection-system-consumer-1.0.jar
```

## Stopping the System

```bash
# Stop services (Ctrl+C in terminal)

# Stop Kafka infrastructure
cd deployment/docker
docker-compose -f kafka.yml down

# Remove volumes (clears data)
docker-compose -f kafka.yml down -v
```

## References

- [Apache Kafka Tutorial - Java Techie](https://www.youtube.com/watch?v=U7RZcBtP6Dw)
- [Kafka Streams Tutorial](https://www.youtube.com/watch?v=e-N3-gMHsVs)
- [Spring Boot Kafka Integration](https://www.youtube.com/watch?v=CsYmFsa2s7U)

## License

This project is for educational and demonstration purposes.