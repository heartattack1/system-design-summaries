Source: https://www.youtube.com/watch?v=nKLjz1INBMA

### Summary of Kafka Transactions and Exactly Once Processing

This video provides an in-depth explanation of **Kafka transactions**, a critical feature introduced in Kafka version 0.11 (2017) to enable **exactly once message processing**. The presenter aims to clarify how Kafka achieves this guarantee, contrasting it with the more common **at least once** and **at most once** message delivery semantics, and discussing the internal mechanisms, failure scenarios, and performance implications.

---

### Core Concepts and Kafka Basics

- **Kafka Topics and Partitions**: Kafka organizes data into topics, which are subdivided into partitions. Each partition is an ordered log of messages.
- **Producers and Consumers**: Producers write messages to Kafka brokers, which respond with acknowledgments. Consumers read messages in order, tracking their progress using offsets.
- **Offset Commitments**: Consumers store offsets locally or commit them to a special internal Kafka topic (`_consumer_offsets`) to enable fault tolerance and resume reading after failures.

---

### Message Delivery Semantics

- **At Least Once**  
  - Producer retries sending messages until acknowledgment is received, potentially causing duplicates.  
  - Consumer commits offsets only after processing, risking reprocessing if failure occurs before commit.

- **At Most Once**  
  - Producer does not retry on missing acknowledgment; messages may be lost if acknowledgment is lost.  
  - Consumer commits offsets immediately after reading, risking message loss if failure occurs before processing.

- **Exactly Once**  
  - Guarantees each message is processed and output exactly once, avoiding duplicates or omissions.
  - Requires atomicity between producing output messages and committing input offsets.

---

### Exactly Once Processing in Kafka

- **Input-Process-Output Cycle**: A consumer reads from an input topic, processes messages, produces output messages to an output topic, and commits offsets atomically.
- **Atomic Writes**: Kafka transactions enable atomic writes to multiple topics and the internal offset topic, ensuring either all or none of these writes become visible downstream.
- **Internal Transactions**: Transactions are internal to Kafka, involving input/output topics and internal offset topics. External data stores are *not* covered by Kafka transactions, leading to potential inconsistencies if external writes are involved.

---

### Transaction Mechanisms and Failure Handling

| Failure Scenario                              | Problem Description                                         | Kafka Solution                                                                                         |
|-----------------------------------------------|-------------------------------------------------------------|-------------------------------------------------------------------------------------------------------|
| Producer duplicate message due to lost ack    | Producer retries sending the same batch, causing duplicates | **Idempotent producer** assigns sequence numbers to batches; duplicates rejected by broker.          |
| Consumer failure after processing but before offset commit | Output message produced twice due to offset not committed   | Transactions ensure atomic commit of output messages and offset commits.                              |
| Zombie consumers (split-brain or network issues) | Multiple consumers with same transaction ID produce duplicates | **Transaction coordinator** assigns epoch numbers; older epochs are fenced off and their messages rejected. |

- **Transaction Coordinator**: Manages transaction state and epoch numbers for producers/consumers using the same transaction ID.
- **Epoch Numbers**: Used to identify and reject messages from old (zombie) producers during failover.
- **Topic Registration**: All components using the same transaction ID must read/write the same topics to ensure correct fencing.

---

### Transaction Lifecycle (Two-Phase Commit)

| Step | Description                                                                                   |
|-------|-----------------------------------------------------------------------------------------------|
| 1     | Producer initializes a transaction with the transaction manager (coordinator).              |
| 2     | Producer writes messages to one or more output topics as part of the transaction.           |
| 3     | Producer requests commit; transaction manager logs a "start commit" marker.                 |
| 4     | Commit markers are written atomically to all involved topics, marking transaction completion.|
| 5     | Transaction manager logs completion, finalizing the transaction.                            |

- This **two-phase commit** ensures atomic visibility of all writes or none at all.
- Reads are blocked until the commit marker is visible, ensuring atomicity from the consumer perspective.

---

### Reading Transactional Data

- Consumers can operate in **read committed** or **read uncommitted** mode.
- In **read committed** mode, consumers ignore messages from open/uncommitted transactions until the commit marker arrives.
- Broker-side buffering is preferred over consumer buffering to avoid memory pressure and maintain ordered processing.

---

### Performance Considerations

- While two-phase commits typically have overhead, Kafka optimizes by:
  - Batching messages into fewer transactions to reduce commit frequency.
  - Sending commit markers only per unique broker, which fan out messages to topic partitions.
- Example statistic cited: committing every 100 ms with 1 KB records results in only ~3% throughput degradation.
- Trade-off: Longer batch intervals reduce throughput impact but increase latency before consumers see committed data.

---

### Stateful Consumers and Transactions

- Kafka supports **stateful processing** by treating local state as a log (write-ahead log) backed by Kafka topics.
- State is reconstructed by replaying Kafka logs, enabling fault tolerance.
- Transactions can span offsets, input/output topics, and state logs, enabling consistent, fault-tolerant stateful processing.

---

### Key Insights

- **Kafka transactions enable exactly once processing within Kafka’s ecosystem**, critical for applications requiring precise, deduplicated outputs.
- Transactions are **not atomic across Kafka and external systems**, limiting their scope.
- The use of **transaction IDs with epochs** is vital to handle failovers and avoid duplicate processing by zombie consumers.
- Kafka’s transaction design balances **performance and consistency**, optimized by batching and broker-side fan-out.
- Understanding Kafka transactions provides a strong foundation for designing robust event-driven and streaming architectures.

---

### Conclusion

Kafka transactions are a powerful feature that provide strong consistency guarantees with minimal performance penalties when used properly. They simplify system design by ensuring atomic writes and offset commits, enabling exactly once message processing in distributed streaming applications. As Kafka is widely adopted in industry, familiarity with its transaction semantics is valuable for both practical system design and interview preparation.

