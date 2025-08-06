# High-Concurrency Ticket Booking Flow (1M Users Competing for 10K Tickets)

This document explains the proposed ticket booking system flow, evaluates its suitability for **1 million concurrent users competing for 10,000 tickets**, and highlights potential optimizations.

---

## **Flow Overview**

The system uses an **asynchronous event-driven architecture** with **Redis for queuing and locking** and **Kafka for event streaming**. The flow consists of the following components:

1. **API Gateway & Order Service**
2. **Order Worker (Queue Consumer & Stock Deduction)**
3. **Order DB Worker (Persistent Storage)**
4. **Order Result Worker (User Status Update)**
5. **Notification Worker (User Notification)**

### **1. API Gateway & Order Service**

```mermaid
sequenceDiagram
    participant User
    participant APIGW as API Gateway
    participant OSvc as Order Service
    participant Redis

    User->>APIGW: POST /tickets/{eventID}/purchase
    APIGW->>OSvc: Validate Token + Rate Limit (Token Bucket)
    OSvc->>Redis: Set Lock (SET queue:user:{eventID}:{userID} false NX EX 300)
    Redis-->>OSvc: Success / Exists

    alt Enter Queue
        OSvc->>Redis: If LLEN < stock * rate && stock > 0 -> RPUSH userID
        OSvc-->>User: QUEUED
    else Reject
        OSvc->>Redis: Release Lock
        OSvc-->>User: SOLD_OUT / ALREADY_IN_QUEUE / QUEUE_FULL
    end
```

**Explanation:**
- Each user request is validated and rate-limited via **Token Bucket**.
- A **Redis Lock** prevents the same user from sending multiple simultaneous requests.
- If queue capacity allows (`LLEN < stock * rate`), the user enters the queue; otherwise, the request is rejected.

---

### **2. Order Worker (Async Queue Consumer)**

```mermaid
sequenceDiagram
    participant OWorker as Order Worker
    participant Redis
    participant MQ as Kafka

    loop Consumes Queue
        OWorker->>Redis: LPOP queue
        Redis-->>OWorker: userID
        OWorker->>Redis: Lua - Deduct stock + Idempotency check
        Redis-->>OWorker: 1=success / 0=failure

        alt Deduct Success
            OWorker->>MQ: Publish CreateOrderCommand
        else Deduct Failed
            OWorker->>MQ: Publish DeductStockFailedEvent
        end
    end
```

**Explanation:**
- Order Worker continuously pops users from the queue.
- A **Lua script** deducts stock atomically and checks for **idempotency**.
- Successful deductions trigger **CreateOrderCommand**; failed deductions trigger **DeductStockFailedEvent**.

---

### **3. Order DB Worker (Persistent Storage)**

```mermaid
sequenceDiagram
    participant ODBW as Order DB Worker
    participant MQ as Kafka
    participant DB

    loop Consume CreateOrderCommand
        MQ->>ODBW: Consume CreateOrderCommand
        ODBW-->>DB: Create Order
        alt Create Order Success
            ODBW->>MQ: Publish OrderCreatedEvent
        else Create Order Failed
            ODBW->>MQ: Publish OrderCreatedFailedEvent
        end
    end
```

**Explanation:**
- Handles database persistence to ensure **eventual consistency**.
- Failures trigger a **CreateOrderFailedEvent** for rollback or user notification.

---

### **4. Order Result Worker (User Status Update)**

```mermaid
sequenceDiagram
    participant ORW as Order Result Worker
    participant MQ as Kafka
    participant Redis

     loop Consume Events
        alt OrderCreatedEvent
            MQ->>ORW: Consume
            ORW->>Redis: SET queue:user:{eventID}:{userID} true XX EX {DurationToEventEndTime}
        else OrderCreatedFailedEvent / DeductStockFailedEvent
            MQ->>ORW: Consume
            ORW->>Redis: DEL queue:user:{eventID}:{userID}
        end
    end
```

**Explanation:**
- Marks user booking result in **Redis**.
- Prevents the same user from booking again if successful.

---

### **5. Notification Worker (User Notification)**

```mermaid
sequenceDiagram
    participant NWorker as Notification Worker
    participant MQ as Kafka
    participant MSGProvider as Message Provider

    loop Consume Events
        alt OrderCreatedEvent
            NWorker->>MQ: Consume
            NWorker->>MSGProvider: "Ticket Reserved, Please Pay"
            MSGProvider-->>User: Send Message
        else OrderCreatedFailedEvent
            NWorker->>MQ: Consume
            NWorker->>MSGProvider: "Ticket Failed"
            MSGProvider-->>User: Send Message
        end
    end
```

**Explanation:**
- Users are notified of their booking result.
- Success: Prompt for payment.
- Failure: Notify that the booking attempt failed.

---

## **Suitability for 1M Users / 10K Tickets**

**Pros:**
1. **Async queue with Redis + Kafka** avoids DB overload.
2. **Redis Lock + Lua stock deduction** ensures **no overselling**.
3. **Event-driven design** decouples services and improves scalability.

**Potential Bottlenecks:**
1. **Redis List as single queue** → could become a **hotspot** under 1M concurrent pushes.
2. **Queue length check (LLEN)** may cause **race conditions** without Lua scripting.
3. **Kafka consumption speed** must match peak order creation speed.
4. **Payment timeout handling** not yet included for **ticket release**.

**Optimizations Recommended:**
- Use **Redis Cluster + Pipeline** to handle 1M concurrent operations.
- Use **Lua script** for atomic `check + push` to avoid race conditions.
- Consider **Redis Stream** or **sharded queues** to reduce single-list pressure.
- Add **payment timeout and ticket release flow**.
- Provide **SSE / WebSocket** for real-time queue updates.

---

## **Conclusion**

The proposed flow is **theoretically feasible** for 1M users competing for 10K tickets **if Redis and Kafka are scaled properly**.  
However, production readiness requires:
- **Sharded / Stream queues**
- **Atomic operations via Lua**
- **Scalable Kafka partitioning**
- **Payment timeout handling**

With these improvements, the architecture can handle extreme high-concurrency scenarios.

