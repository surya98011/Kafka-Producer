# Running Kafka Locally with Kafka Producer Library

## Your Kafka Installation
- **Location**: `C:\kafka_2.13-3.9.1`
- **Version**: Kafka 3.9.1 with Scala 2.13

---

## Step 1: Start Zookeeper

Open **Terminal 1** and run:

```powershell
cd C:\kafka_2.13-3.9.1

# Start Zookeeper (required before Kafka)
.\bin\windows\zookeeper-server-start.bat .\config\zookeeper.properties
```

**Expected output**: `INFO binding to port 0.0.0.0/0.0.0.0:2181`

> ⚠️ Keep this terminal open. Zookeeper must run while Kafka is running.

---

## Step 2: Start Kafka Broker

Open **Terminal 2** and run:

```powershell
cd C:\kafka_2.13-3.9.1

# Start Kafka Broker
.\bin\windows\kafka-server-start.bat .\config\server.properties
```

**Expected output**: `INFO [KafkaServer id=0] started`

> ⚠️ Keep this terminal open. This is your Kafka broker.

---

## Step 3: Create Test Topics (Optional)

Open **Terminal 3** and run:

```powershell
cd C:\kafka_2.13-3.9.1

# Create test topic
.\bin\windows\kafka-topics.bat --create --topic test-events --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1

# Create DLQ topic
.\bin\windows\kafka-topics.bat --create --topic test-events.dlq --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1

# List all topics
.\bin\windows\kafka-topics.bat --list --bootstrap-server localhost:9092
```

---

## Step 4: Start Kafka Producer Library

Open **Terminal 4** and run:

```powershell
# Navigate to the project
cd "C:\Users\SURYA KANT PANDEY\.gemini\antigravity\playground\vector-skylab"

# Set Java environment
$env:JAVA_HOME = "C:\Program Files\Java\jdk-25.0.2"
$env:PATH = "C:\Gradle\gradle-9.3.1-bin\gradle-9.3.1\bin;$env:JAVA_HOME\bin;$env:PATH"

# Run the application
gradle bootRun
```

**Expected output**: `Started KafkaProducerLibraryApplication in X seconds`

The application will be available at: **http://localhost:8080**

---

## Step 5: Test the Endpoints

### Health Check
```powershell
curl http://localhost:8080/api/kafka/health
```

### Simple Publish (Fire & Forget)
```powershell
$body = @{
    topic = "test-events"
    eventType = "ORDER_CREATED"
    data = @{
        orderId = "ORD-12345"
        amount = 299.99
    }
} | ConvertTo-Json

Invoke-RestMethod -Uri "http://localhost:8080/api/kafka/simple" -Method POST -Body $body -ContentType "application/json"
```

### Async Publish (With Acknowledgement)
```powershell
$body = @{
    topic = "test-events"
    eventType = "PAYMENT_PROCESSED"
    data = @{
        paymentId = "PAY-67890"
        status = "COMPLETED"
    }
} | ConvertTo-Json

Invoke-RestMethod -Uri "http://localhost:8080/api/kafka/async" -Method POST -Body $body -ContentType "application/json"
```

### Batch Publish (100 messages)
```powershell
$body = @{
    topic = "test-events"
    eventType = "BULK_EVENT"
    count = 100
    data = @{ source = "batch-test" }
} | ConvertTo-Json

Invoke-RestMethod -Uri "http://localhost:8080/api/kafka/batch" -Method POST -Body $body -ContentType "application/json"
```

---

## Step 6: Consume Messages (Verify)

Open **Terminal 5** to see the messages:

```powershell
cd C:\kafka_2.13-3.9.1

# Consume messages from topic
.\bin\windows\kafka-console-consumer.bat --topic test-events --from-beginning --bootstrap-server localhost:9092
```

You'll see the JSON messages you sent!

---

## Step 7: Kafka UI (Optional - Using Docker)

If you have Docker, you can use Kafka UI for a web interface:

```powershell
docker run -d --name kafka-ui -p 8090:8080 -e KAFKA_CLUSTERS_0_NAME=local -e KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS=host.docker.internal:9092 provectuslabs/kafka-ui
```

Then access: **http://localhost:8090**

### Alternative: Kafdrop (also via Docker)
```powershell
docker run -d --name kafdrop -p 9000:9000 -e KAFKA_BROKERCONNECT=host.docker.internal:9092 obsidiandynamics/kafdrop
```

Access: **http://localhost:9000**

---

## Quick Reference Commands

| Action | Command |
|--------|---------|
| List topics | `.\bin\windows\kafka-topics.bat --list --bootstrap-server localhost:9092` |
| Describe topic | `.\bin\windows\kafka-topics.bat --describe --topic test-events --bootstrap-server localhost:9092` |
| Delete topic | `.\bin\windows\kafka-topics.bat --delete --topic test-events --bootstrap-server localhost:9092` |
| Consumer groups | `.\bin\windows\kafka-consumer-groups.bat --list --bootstrap-server localhost:9092` |

---

## Ports Summary

| Service | Port |
|---------|------|
| Zookeeper | 2181 |
| Kafka Broker | 9092 |
| Spring Boot App | 8080 |
| Kafka UI (Docker) | 8090 |
| Kafdrop (Docker) | 9000 |

---

## Stopping Services

```powershell
# Stop in reverse order:
# 1. Stop Spring Boot app: Ctrl+C in Terminal 4
# 2. Stop Kafka: Ctrl+C in Terminal 2
# 3. Stop Zookeeper: Ctrl+C in Terminal 1

# Or manually:
cd C:\kafka_2.13-3.9.1
.\bin\windows\kafka-server-stop.bat
.\bin\windows\zookeeper-server-stop.bat
```

---

## Troubleshooting

### "Address already in use" error
```powershell
# Find process using port
netstat -ano | findstr ":9092"
netstat -ano | findstr ":2181"

# Kill process by PID
taskkill /PID <PID> /F
```

### "Connection refused" in Spring Boot
- Make sure Kafka is running on `localhost:9092`
- Check `application.yml` has correct `bootstrap-servers`

### Messages not appearing in consumer
- Make sure topic exists
- Check partition assignment
- Use `--from-beginning` flag
