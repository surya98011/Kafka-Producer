# Apache Kafka System Design - Complete HLD & LLD Guide

> **For**: Interview Preparation & Deep Understanding  
> **Level**: High-Level Design (HLD) + Low-Level Design (LLD)  
> **Author**: SkyLab Engineering

---

## Table of Contents

1. [High-Level Architecture](#high-level-architecture)
2. [Core Components Deep Dive](#core-components-deep-dive)
3. [Leader & Follower Architecture](#leader--follower-architecture)
4. [Producer Message Flow](#producer-message-flow)
5. [Partition Strategy & Routing](#partition-strategy--routing)
6. [Consumer Group Coordination](#consumer-group-coordination)
7. [Replication & Fault Tolerance](#replication--fault-tolerance)
8. [Low-Level Design Details](#low-level-design-details)
9. [Interview Questions & Answers](#interview-questions--answers)

---

## High-Level Architecture

### What is Kafka?

Apache Kafka is a **distributed event streaming platform** designed for:
- **High throughput**: Millions of messages per second
- **Fault tolerance**: Data replication across multiple nodes
- **Durability**: Persistent storage with configurable retention
- **Scalability**: Horizontal scaling through partitions

### HLD Overview Diagram

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                              KAFKA CLUSTER                                       │
│                                                                                  │
│  ┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐             │
│  │   BROKER 1      │    │   BROKER 2      │    │   BROKER 3      │             │
│  │                 │    │                 │    │                 │             │
│  │ ┌─────────────┐ │    │ ┌─────────────┐ │    │ ┌─────────────┐ │             │
│  │ │ Topic-A P0  │ │    │ │ Topic-A P1  │ │    │ │ Topic-A P2  │ │             │
│  │ │  (LEADER)   │ │    │ │  (LEADER)   │ │    │ │  (LEADER)   │ │             │
│  │ └─────────────┘ │    │ └─────────────┘ │    │ └─────────────┘ │             │
│  │ ┌─────────────┐ │    │ ┌─────────────┐ │    │ ┌─────────────┐ │             │
│  │ │ Topic-A P1  │ │    │ │ Topic-A P2  │ │    │ │ Topic-A P0  │ │             │
│  │ │ (FOLLOWER)  │ │    │ │ (FOLLOWER)  │ │    │ │ (FOLLOWER)  │ │             │
│  │ └─────────────┘ │    │ └─────────────┘ │    │ └─────────────┘ │             │
│  └─────────────────┘    └─────────────────┘    └─────────────────┘             │
│            ▲                    ▲                    ▲                          │
│            │                    │                    │                          │
│            └────────────────────┼────────────────────┘                          │
│                                 │                                               │
│                    ┌────────────┴────────────┐                                  │
│                    │     ZOOKEEPER / KRAFT    │                                  │
│                    │  (Cluster Coordination)  │                                  │
│                    └──────────────────────────┘                                  │
└─────────────────────────────────────────────────────────────────────────────────┘
          ▲                       ▲                       ▲
          │                       │                       │
    ┌─────┴─────┐           ┌─────┴─────┐           ┌─────┴─────┐
    │ PRODUCER  │           │ PRODUCER  │           │ CONSUMER  │
    │  (App 1)  │           │  (App 2)  │           │  GROUP    │
    └───────────┘           └───────────┘           └───────────┘
```

---

## Core Components Deep Dive

### 1. Broker

A **Broker** is a Kafka server that:
- Stores message data on disk
- Serves client requests (produce/fetch)
- Manages partition replicas
- Handles replication protocol

```
┌──────────────────────────────────────────────────┐
│                    BROKER                         │
│                                                  │
│  ┌──────────────┐    ┌──────────────────────┐   │
│  │  Network     │    │  Request Handler     │   │
│  │  Threads     │───►│  Thread Pool         │   │
│  └──────────────┘    └──────────────────────┘   │
│                              │                   │
│         ┌────────────────────┼─────────────────┐│
│         ▼                    ▼                 ▼││
│  ┌─────────────┐    ┌─────────────┐   ┌─────────┤│
│  │   Log       │    │ Replication │   │ Offset  ││
│  │  Manager    │    │   Manager   │   │ Manager ││
│  └─────────────┘    └─────────────┘   └─────────┤│
│         │                                       ││
│         ▼                                       ││
│  ┌────────────────────────────────────────────┐ ││
│  │              DISK STORAGE                   │ ││
│  │  /kafka-logs/topic-partition/               │ ││
│  └────────────────────────────────────────────┘ ││
└──────────────────────────────────────────────────┘
```

### 2. Topic

A **Topic** is a logical channel for messages:
- Named stream of records
- Divided into **partitions** for parallelism
- Each partition is an ordered, immutable sequence

### 3. Partition

A **Partition** is the fundamental unit of parallelism:
- Ordered sequence of messages
- Each message has a unique **offset**
- Only ONE consumer per partition in a consumer group

```
Topic: orders (3 partitions)
┌────────────────────────────────────────────────────────────────┐
│ Partition 0: [Msg0][Msg1][Msg2][Msg3][Msg4]...  → Offset 0-4   │
├────────────────────────────────────────────────────────────────┤
│ Partition 1: [Msg0][Msg1][Msg2]...             → Offset 0-2   │
├────────────────────────────────────────────────────────────────┤
│ Partition 2: [Msg0][Msg1][Msg2][Msg3]...       → Offset 0-3   │
└────────────────────────────────────────────────────────────────┘
```

### 4. Offset

An **Offset** is a unique identifier for each message within a partition:
- Sequential, monotonically increasing
- Used by consumers to track progress
- Stored in `__consumer_offsets` topic

---

## Leader & Follower Architecture

### Key Concept: Partition Leadership

Every partition has exactly **ONE leader** and **zero or more followers**.

```
                    ┌─────────────────────────────────────┐
                    │        PARTITION LEADERSHIP         │
                    └─────────────────────────────────────┘

Topic: payments, Partition: 0
Replication Factor: 3

┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│    BROKER 1     │    │    BROKER 2     │    │    BROKER 3     │
│                 │    │                 │    │                 │
│  ┌───────────┐  │    │  ┌───────────┐  │    │  ┌───────────┐  │
│  │ P0        │  │    │  │ P0        │  │    │  │ P0        │  │
│  │ ★ LEADER  │  │    │  │ FOLLOWER  │  │    │  │ FOLLOWER  │  │
│  └───────────┘  │    │  └───────────┘  │    │  └───────────┘  │
│       ▲         │    │       ▲         │    │       ▲         │
└───────┼─────────┘    └───────┼─────────┘    └───────┼─────────┘
        │                      │                      │
        │              ┌───────┴───────┐              │
        │              │  Replication  │              │
        └──────────────┤    Protocol   ├──────────────┘
                       └───────────────┘
```

### Leader Responsibilities

| Responsibility | Description |
|----------------|-------------|
| **Handle ALL Writes** | All producer messages go to the leader |
| **Handle ALL Reads** | All consumer fetches go to the leader (by default) |
| **Manage ISR** | Track which followers are in-sync |
| **Acknowledge Writes** | Respond to producers based on `acks` setting |

### Follower Responsibilities

| Responsibility | Description |
|----------------|-------------|
| **Replicate Data** | Continuously fetch data from leader |
| **Stay In-Sync** | Keep up with leader's log |
| **Ready for Failover** | Take over if leader fails |
| **No Client Serving** | Don't handle produce/consume directly |

### In-Sync Replicas (ISR)

The **ISR** is the set of replicas that are:
1. Alive and connected to ZooKeeper/KRaft
2. Fully caught up with the leader (within `replica.lag.time.max.ms`)

```
ISR Example:

Leader (Broker 1):     [0][1][2][3][4][5][6][7][8][9]  ← LEO = 10
                                                        (Log End Offset)

Follower (Broker 2):   [0][1][2][3][4][5][6][7][8][9]  ← Fully synced ✓
                                                        (IN ISR)

Follower (Broker 3):   [0][1][2][3][4][5]              ← Lagging ✗
                                                        (OUT OF ISR)
```

### High Watermark (HW)

The **High Watermark** is the offset up to which all ISR replicas have replicated:
- Consumers can only read up to HW
- Ensures consistency during leader failover

```
Leader Log:        [0][1][2][3][4][5][6][7][8][9]
                                          ▲
                                          │
                              High Watermark = 7
                              (All ISR replicas have 0-7)

Follower 1:        [0][1][2][3][4][5][6][7][8]     ← Ahead of HW
Follower 2:        [0][1][2][3][4][5][6][7]        ← At HW
```

---

## Producer Message Flow

### Complete Message Journey (Step by Step)

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                    PRODUCER MESSAGE FLOW (LLD)                                │
└──────────────────────────────────────────────────────────────────────────────┘

Step 1: Producer sends message
        ┌─────────────┐
        │  PRODUCER   │
        │             │
        │ key="user1" │
        │ value={...} │
        └──────┬──────┘
               │
               ▼
Step 2: Serialization & Partitioning
        ┌─────────────────────────────────────────┐
        │         PRODUCER INTERNALS               │
        │                                          │
        │  ┌────────────┐    ┌─────────────────┐  │
        │  │ Serializer │───►│  Partitioner    │  │
        │  │ (Key+Value)│    │  (Pick Partition)│  │
        │  └────────────┘    └────────┬────────┘  │
        │                             │           │
        │              ┌──────────────▼─────────┐ │
        │              │    Record Accumulator   │ │
        │              │    (Batching Buffer)    │ │
        │              └──────────────┬─────────┘ │
        │                             │           │
        │              ┌──────────────▼─────────┐ │
        │              │     Sender Thread       │ │
        │              │  (Background I/O)       │ │
        │              └──────────────┬─────────┘ │
        └─────────────────────────────┼───────────┘
                                      │
               ┌──────────────────────┘
               │
               ▼
Step 3: Network Request to Broker
        ┌─────────────────────────────────────────┐
        │         KAFKA BROKER (Leader)           │
        │                                          │
        │  ┌─────────────────────────────────┐    │
        │  │     Request Handler Thread       │    │
        │  └──────────────┬──────────────────┘    │
        │                 │                        │
        │                 ▼                        │
        │  ┌─────────────────────────────────┐    │
        │  │       Log Append (Write)         │    │
        │  │  Topic: orders                   │    │
        │  │  Partition: 2                    │    │
        │  │  Offset: 1542                    │    │
        │  └──────────────┬──────────────────┘    │
        │                 │                        │
        │                 ▼                        │
        │  ┌─────────────────────────────────┐    │
        │  │      Replication to Followers    │    │
        │  │      (Based on acks setting)     │    │
        │  └──────────────┬──────────────────┘    │
        │                 │                        │
        └─────────────────┼────────────────────────┘
                          │
                          ▼
Step 4: Producer Receives Acknowledgement
        ┌─────────────────────────────────────────┐
        │  RecordMetadata:                        │
        │    - topic: "orders"                    │
        │    - partition: 2                       │
        │    - offset: 1542                       │
        │    - timestamp: 1707445842000           │
        └─────────────────────────────────────────┘
```

### Producer `acks` Configuration

| acks Value | Behavior | Latency | Durability |
|------------|----------|---------|------------|
| `acks=0` | Fire and forget, no wait | Lowest | None |
| `acks=1` | Wait for leader ACK only | Medium | Leader only |
| `acks=all` | Wait for ALL ISR replicas | Highest | Maximum |

```
acks=0:
Producer ──► Leader ──► [No response awaited]
                        Producer continues immediately

acks=1:
Producer ──► Leader ──► Leader writes to log
         ◄───────────── Leader sends ACK
Producer continues

acks=all:
Producer ──► Leader ──► Leader writes to log
                    ──► Followers replicate
         ◄───────────── Leader sends ACK after ISR caught up
Producer continues
```

---

## Partition Strategy & Routing

### How is Partition Selected?

The partition is determined by the **Partitioner** strategy:

```java
// Default Partitioning Logic (Simplified)
public int partition(String topic, Object key, byte[] keyBytes, 
                     Object value, byte[] valueBytes, Cluster cluster) {
    
    List<PartitionInfo> partitions = cluster.partitionsForTopic(topic);
    int numPartitions = partitions.size();
    
    if (keyBytes == null) {
        // No key: Use sticky partitioner (batch-aware round-robin)
        return stickyPartitionCache.partition(topic, cluster);
    } else {
        // With key: Hash-based assignment (consistent per key)
        return Utils.toPositive(Utils.murmur2(keyBytes)) % numPartitions;
    }
}
```

### Partitioning Strategies

| Strategy | When Key is... | Behavior |
|----------|----------------|----------|
| **Hash-Based** | Present | `hash(key) % numPartitions` → Same key always goes to same partition |
| **Sticky Partitioner** | Null | Sticks to one partition per batch, then rotates |
| **Round-Robin** | Null (older Kafka) | Distributes evenly across partitions |
| **Custom** | Any | Implement `Partitioner` interface |

### Partition Selection Flowchart

```
              ┌─────────────────────┐
              │   Producer.send()   │
              └──────────┬──────────┘
                         │
                         ▼
              ┌─────────────────────┐
              │  Is partition       │
              │  explicitly set?    │
              └──────────┬──────────┘
                    │    │
              ┌─────┘    └─────┐
              ▼                ▼
           [YES]            [NO]
              │                │
              ▼                ▼
    ┌─────────────────┐   ┌─────────────────┐
    │ Use specified   │   │   Is key null?  │
    │   partition     │   └────────┬────────┘
    └─────────────────┘       │         │
                        ┌─────┘         └─────┐
                        ▼                     ▼
                     [YES]                  [NO]
                        │                     │
                        ▼                     ▼
           ┌─────────────────────┐   ┌─────────────────────┐
           │ Sticky Partitioner  │   │   Hash Partitioner  │
           │ (Batch-aware)       │   │  hash(key) % parts  │
           └─────────────────────┘   └─────────────────────┘
```

### Example: Message Routing

```
Topic: user-events (4 partitions: P0, P1, P2, P3)

Message 1: key="user-123", value={login event}
  → hash("user-123") % 4 = 2 → Goes to P2

Message 2: key="user-123", value={purchase event}
  → hash("user-123") % 4 = 2 → Goes to P2 (same partition!)

Message 3: key="user-456", value={login event}
  → hash("user-456") % 4 = 0 → Goes to P0

Message 4: key=null, value={system event}
  → Sticky: Goes to current sticky partition (e.g., P1)
```

**Key Insight**: Same key = Same partition = **Ordering guaranteed** for that key!

---

## Consumer Group Coordination

### Consumer Group Mechanics

```
┌────────────────────────────────────────────────────────────────────────────┐
│                    CONSUMER GROUP COORDINATION                              │
└────────────────────────────────────────────────────────────────────────────┘

Topic: orders (6 partitions)
Consumer Group: order-processor

┌─────────────────────────────────────────────────────────────────┐
│                      GROUP COORDINATOR                          │
│                   (One Broker Elected)                          │
│                                                                 │
│  Manages:                                                       │
│  • Group membership                                             │
│  • Partition assignment                                         │
│  • Offset commits                                               │
│  • Rebalancing                                                  │
└─────────────────────────────────────────────────────────────────┘
                              │
           ┌──────────────────┼──────────────────┐
           │                  │                  │
           ▼                  ▼                  ▼
    ┌─────────────┐    ┌─────────────┐    ┌─────────────┐
    │ Consumer 1  │    │ Consumer 2  │    │ Consumer 3  │
    │             │    │             │    │             │
    │ P0, P1      │    │ P2, P3      │    │ P4, P5      │
    └─────────────┘    └─────────────┘    └─────────────┘
```

### Partition Assignment Strategies

| Strategy | Description | Use Case |
|----------|-------------|----------|
| **Range** | Assigns partition ranges to consumers | Simple, but can be unbalanced |
| **RoundRobin** | Distributes partitions evenly | Better balance |
| **Sticky** | Minimizes partition movement on rebalance | Less disruption |
| **CooperativeSticky** | Incremental rebalancing | Production recommended |

### Rebalancing Process

```
Timeline of Rebalance (Consumer 3 joins):

t0: Consumer Group
    ┌────────────┐    ┌────────────┐
    │ Consumer 1 │    │ Consumer 2 │
    │ P0, P1, P2 │    │ P3, P4, P5 │
    └────────────┘    └────────────┘

t1: Consumer 3 Joins → Triggers Rebalance
    ┌──────────────────────────────────────┐
    │     REBALANCE IN PROGRESS            │
    │     All consumers pause              │
    └──────────────────────────────────────┘

t2: New Assignment
    ┌────────────┐    ┌────────────┐    ┌────────────┐
    │ Consumer 1 │    │ Consumer 2 │    │ Consumer 3 │
    │ P0, P1     │    │ P2, P3     │    │ P4, P5     │
    └────────────┘    └────────────┘    └────────────┘
```

---

## Replication & Fault Tolerance

### Replication Flow

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                         REPLICATION PROTOCOL                                  │
└──────────────────────────────────────────────────────────────────────────────┘

Step 1: Producer writes to Leader
                    │
                    ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│  LEADER (Broker 1)                                                          │
│                                                                             │
│  Log: [0][1][2][3][4][5][6][7][8][9]                                       │
│                                ▲                                            │
│                       New Message (offset 9)                                │
│                                                                             │
│  LEO (Log End Offset) = 10                                                  │
│  HW (High Watermark) = 8                                                    │
└─────────────────────────────────────────────────────────────────────────────┘
                    │
     ┌──────────────┴──────────────┐
     │                             │
     ▼                             ▼
Step 2: Followers fetch from Leader

┌─────────────────────────┐    ┌─────────────────────────┐
│  FOLLOWER (Broker 2)    │    │  FOLLOWER (Broker 3)    │
│                         │    │                         │
│  Fetch Request:         │    │  Fetch Request:         │
│  "Give me from offset 8"│    │  "Give me from offset 7"│
│                         │    │                         │
│  Log: [0][1][2]...[8][9]│    │  Log: [0][1][2]...[7]   │
│                         │    │                         │
│  LEO = 10 (Synced!)     │    │  LEO = 8 (Lagging)      │
└─────────────────────────┘    └─────────────────────────┘

Step 3: Leader updates High Watermark
     - Broker 2 caught up (LEO = 10)
     - Broker 3 at offset 8
     - HW = min(LEOs of ISR) = 8 (if Broker 3 in ISR)
     - If Broker 3 removed from ISR, HW could advance to 10
```

### Leader Election Process

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                         LEADER ELECTION                                       │
└──────────────────────────────────────────────────────────────────────────────┘

Before Failure:
┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│  Broker 1   │    │  Broker 2   │    │  Broker 3   │
│  ★ LEADER   │    │  Follower   │    │  Follower   │
│  ISR: [1,2] │    │  (In ISR)   │    │  (Not ISR)  │
└──────┬──────┘    └─────────────┘    └─────────────┘
       │
       ╳  (Broker 1 crashes)
       
After Failure:
┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│  Broker 1   │    │  Broker 2   │    │  Broker 3   │
│   (DOWN)    │    │  ★ LEADER   │    │  Follower   │
│             │    │  ISR: [2]   │    │  (Catching  │
└─────────────┘    └─────────────┘    │    up...)   │
                                       └─────────────┘

Election Rules:
1. New leader chosen from ISR only (by default)
2. Broker 2 elected (it was in ISR)
3. Broker 3 NOT eligible (wasn't in ISR, might have data loss)
```

### Unclean Leader Election

| Setting | Behavior | Data Safety |
|---------|----------|-------------|
| `unclean.leader.election.enable=false` | Only ISR can become leader | **Safe** |
| `unclean.leader.election.enable=true` | Any replica can become leader | **Risk of data loss** |

---

## Low-Level Design Details

### Kafka Log Segment Structure

```
/kafka-logs/topic-partition/
│
├── 00000000000000000000.log      ← Active segment
├── 00000000000000000000.index    ← Offset index
├── 00000000000000000000.timeindex← Time index
├── 00000000000000123456.log      ← Older segment (starts at offset 123456)
├── 00000000000000123456.index
├── 00000000000000123456.timeindex
└── leader-epoch-checkpoint       ← Leader epoch tracking
```

### Message Format (Record Batch v2)

```
┌──────────────────────────────────────────────────────────────────┐
│                      RECORD BATCH                                 │
├──────────────────────────────────────────────────────────────────┤
│ baseOffset        : int64   → First offset in batch              │
│ batchLength       : int32   → Size of entire batch               │
│ partitionLeaderEpoch: int32 → Leader epoch when written          │
│ magic             : int8    → Version (2)                        │
│ crc               : uint32  → CRC32C of records                  │
│ attributes        : int16   → Compression, timestamps            │
│ lastOffsetDelta   : int32   → Offset of last record              │
│ baseTimestamp     : int64   → Timestamp of first record          │
│ maxTimestamp      : int64   → Timestamp of last record           │
│ producerId        : int64   → For idempotent/transactional       │
│ producerEpoch     : int16   → Producer epoch                     │
│ baseSequence      : int32   → First sequence number              │
│ records           : [Record]→ Actual messages                    │
└──────────────────────────────────────────────────────────────────┘

┌──────────────────────────────────────────────────────────────────┐
│                         RECORD                                    │
├──────────────────────────────────────────────────────────────────┤
│ length            : varint  → Size of record                     │
│ attributes        : int8    → Record-level attributes            │
│ timestampDelta    : varlong → Delta from baseTimestamp           │
│ offsetDelta       : varint  → Delta from baseOffset              │
│ keyLength         : varint  → Length of key (-1 if null)         │
│ key               : byte[]  → Key bytes                          │
│ valueLength       : varint  → Length of value                    │
│ value             : byte[]  → Value bytes                        │
│ headers           : [Header]→ Key-value headers                  │
└──────────────────────────────────────────────────────────────────┘
```

### Index File Structure

```
Offset Index (.index):
┌─────────────────────────────────────────────────────────────────┐
│ [Relative Offset: 4 bytes] [Physical Position: 4 bytes]        │
│        100                        4096                          │
│        200                        8192                          │
│        300                       12288                          │
│        ...                         ...                          │
└─────────────────────────────────────────────────────────────────┘

Searching for offset 150:
1. Binary search in index → Find entry ≤ 150 → Entry 100 at position 4096
2. Scan log file from position 4096 until offset 150 found
```

### ZooKeeper vs KRaft Metadata

| Component | ZooKeeper Mode | KRaft Mode |
|-----------|----------------|------------|
| Broker Registration | `/brokers/ids/{id}` | Controller quorum |
| Topic Config | `/config/topics/{topic}` | `__cluster_metadata` topic |
| Controller Election | `/controller` ephemeral | Raft leader election |
| ISR State | `/brokers/topics/{topic}/partitions/{p}/state` | Metadata log |

---

## Interview Questions & Answers

### Q1: How does Kafka achieve exactly-once semantics?

**Answer**: Through **Idempotent Producer** + **Transactions**:

1. **Idempotent Producer** (`enable.idempotence=true`):
   - Producer assigned unique PID (Producer ID)
   - Each message has sequence number
   - Broker deduplicates based on (PID, Partition, Sequence)

2. **Transactions** (`transactional.id=...`):
   - Atomic writes across multiple partitions/topics
   - Uses Two-Phase Commit internally
   - Consumer reads only committed messages (`isolation.level=read_committed`)

---

### Q2: What happens when a broker fails?

**Answer**:
1. **Detection**: ZooKeeper/KRaft detects broker disconnect (session timeout)
2. **ISR Update**: Controller removes broker from all ISR lists
3. **Leader Election**: For partitions where failed broker was leader, new leader elected from ISR
4. **Rebalance**: Consumer groups rebalance if consumers were connected to that broker
5. **Recovery**: When broker returns, it catches up as follower

---

### Q3: How does partition rebalancing work?

**Answer**:
1. **Trigger**: Consumer joins/leaves, subscription changes, or heartbeat timeout
2. **JoinGroup**: All consumers send JoinGroup to coordinator
3. **Leader Election**: One consumer becomes group leader
4. **Assignment**: Leader computes partition assignment using chosen strategy
5. **SyncGroup**: Leader sends assignment to coordinator
6. **Distribution**: Coordinator distributes assignments to all consumers
7. **Resume**: Consumers start consuming assigned partitions

---

### Q4: Why can't we have more consumers than partitions?

**Answer**: 
- Each partition can only be consumed by **one consumer** in a group
- Extra consumers sit idle (no partitions to consume)
- This is by design to ensure ordering within partition
- Solution: Increase partition count if you need more parallelism

---

### Q5: How does Kafka ensure message ordering?

**Answer**:
- **Within Partition**: Messages are strictly ordered by offset
- **Across Partitions**: No ordering guarantee
- **Strategy**: Use same key for related messages → Same partition → Ordered
- **Caveat**: With `max.in.flight.requests.per.connection > 1` and retries, ordering can break unless using idempotent producer

---

### Q6: Explain the role of `min.insync.replicas`

**Answer**:
- Works with `acks=all`
- Producer write succeeds only if at least `min.insync.replicas` replicas acknowledge
- Prevents writes when cluster is degraded
- Example: `replication.factor=3`, `min.insync.replicas=2`
  - Cluster can tolerate 1 broker failure
  - If 2 brokers fail, writes are rejected (NotEnoughReplicasException)

---

### Q7: What's the difference between log compaction and retention?

| Aspect | Retention | Log Compaction |
|--------|-----------|----------------|
| **Deletion Basis** | Time or size | Key-based deduplication |
| **Keeps** | Recent messages | Latest value per key |
| **Use Case** | Event streaming | Changelog/state store |
| **Configuration** | `retention.ms`, `retention.bytes` | `cleanup.policy=compact` |

---

### Q8: How would you design a system for 1M messages/second?

**Answer**:
1. **Partitions**: 100+ partitions for parallelism
2. **Producers**: 
   - Batch messages (`linger.ms=5-10`)
   - Use compression (`compression.type=lz4`)
   - `acks=1` for speed or `acks=all` for durability
3. **Brokers**: 
   - Dedicated broker cluster
   - SSDs for storage
   - 10+ brokers for load distribution
4. **Consumers**: 
   - Consumer group with many consumers
   - Fetch in large batches (`fetch.max.bytes`)
5. **Monitoring**: Track lag, throughput, latency

---

## Quick Reference Card

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                      KAFKA QUICK REFERENCE                                   │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  MESSAGE FLOW:                                                              │
│  Producer → Serializer → Partitioner → Batch → Network → Leader Broker     │
│                                                                             │
│  RELIABILITY LEVELS:                                                        │
│  acks=0 (fire-forget) < acks=1 (leader) < acks=all (ISR sync)              │
│                                                                             │
│  KEY FORMULAS:                                                              │
│  • Partition = hash(key) % num_partitions                                   │
│  • Max Consumers = num_partitions (in one group)                            │
│  • HW = min(LEO of all ISR replicas)                                        │
│                                                                             │
│  ISR CRITERIA:                                                              │
│  • Connected to ZK/Controller                                               │
│  • Caught up within replica.lag.time.max.ms                                 │
│                                                                             │
│  ORDERING GUARANTEE:                                                        │
│  • Same key → Same partition → Ordered                                      │
│  • Different keys → May be different partitions → No order                  │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

*Document Version: 1.0 | Last Updated: February 2026*
