# Kafka Order Event Lab

Stage 1 follows an order event from an HTTP request to a Kafka broker and back to a Spring listener.

`HTTP POST → OrderController → Kafka (orders, 3 partitions) → InventoryListener`

The API simulates events. The inventory listener logs them. You can place or cancel any order ID for the experiment.

## Run in IntelliJ

1. Install JDK 21 and start Docker Desktop.
2. Extract the ZIP. Open its `kafka-order-event-lab` folder in IntelliJ as a Maven project and set the Project SDK to Java 21. Let Maven finish syncing.
3. In the IntelliJ terminal, from the folder containing `compose.yaml`, start Kafka.

   ```sh
   docker compose up -d
   ```

4. Once the broker is ready, open `OrderLabApplication.java` and run its `main` method. Spring creates the `orders` topic on startup.

   To check broker readiness or confirm the topic has three partitions, use the commands below. If the broker is still starting, retry the first command.

   ```sh
   docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
   docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders
   ```

## First experiment

Run these one at a time from PowerShell or the IntelliJ terminal. Wait for the first response before sending the cancellation.

```sh
curl.exe -X POST http://localhost:8080/orders/O-101/place
curl.exe -X POST http://localhost:8080/orders/O-101/cancel
curl.exe -X POST http://localhost:8080/orders/O-102/place
```

On macOS or Linux use `curl` in place of `curl.exe`.

- Compare the HTTP response with the IntelliJ console. The same topic, partition, offset, and event ID identify the record on both sides. The HTTP response confirms the producer received a broker acknowledgment. The log shows the listener reached its logging statement.
- Compare the two `O-101` events. Expect the same partition, an increasing offset, and different event IDs. `O-102` can land on that same partition too. Try more IDs until you see a different partition.
- Give Spring time to commit, then stop and restart the app while Kafka stays up. The `inventory` group should resume from its committed offsets. To try a replay, stop the app, change `GROUP_ID` in `InventoryListener` to a fresh name such as `inventory-replay`, and restart. The fresh group reads retained records from the earliest available offsets.
- Optional. Inspect the original group's committed offsets and lag while the app is running.

  ```sh
  docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group inventory
  ```

## Where to read the code

1. `OrderController.java` creates the event and sends it with `orderId` as the Kafka key.
2. `OrderLabApplication.java` declares the topic and its partition count.
3. `InventoryListener.java` reads the event and prints the record metadata.
4. `application.yml` configures serializers, acknowledgments, and consumer offset behavior.

Stop the app in IntelliJ when finished. Use `docker compose stop` to stop Kafka while keeping the broker container for the next session. Restart it with `docker compose up -d`.
