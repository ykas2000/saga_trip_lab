# Weekend Trip Saga Lab

**Mastering Distributed Sagas** — Orchestration, Choreography, Idempotent Retries, and the Pivot (Irreversible) Transaction pattern, built in pure Python (`asyncio`, `dataclasses`, `uuid`) using Airline, Hotel, Cab, and Non-Refundable Concert Ticket services.

---

## 1. What This Lab Is About

Booking a weekend trip touches **four independent companies**. Each one commits immediately in its own system, so there is **no shared database `ROLLBACK`**. If a later step fails, earlier steps must be undone with **compensating actions** (semantic undo, e.g. refunds).

The lab classifies each step into one of three saga transaction types:

| Step & Service | Saga Classification | Undo Strategy | NetPulse Equivalent |
|---|---|---|---|
| 1. Airline Ticket (₹6,000)<br>2. Hotel Room (₹8,000)<br>3. Airport Cab (₹1,200) | **Compensatable** | LIFO semantic undo: Cancel Cab → Cancel Hotel → Cancel Flight | `register_node` → `assign_probe_slot` → `enable_alert_rule` |
| 4. Non-Refundable Concert Ticket (₹3,500) | **Pivot** (point of no return) | **Cannot be undone** — must run LAST | Paging on-call SRE / charging a card |
| 5. Itinerary Email / Loyalty Points | **Retryable** | Bounded retries + idempotency keys | Audit events from a Transactional Outbox |

> **Golden Rule:** Never put a non-refundable step before a cancellable step. Order is always
> **Compensatable steps → Pivot → Retryable steps**.

### Saga Ordering Illustration

```mermaid
flowchart LR
    subgraph C["Compensatable (reversible)"]
        F["✈ Flight<br/>₹6,000"] --> H["🏨 Hotel<br/>₹8,000"] --> CB["🚕 Cab<br/>₹1,200"]
    end
    subgraph P["Pivot (irreversible)"]
        CT["🎫 Concert<br/>₹3,500<br/>NON-REFUNDABLE"]
    end
    subgraph R["Retryable (must eventually succeed)"]
        E["📧 Itinerary Email<br/>⭐ Loyalty Points"]
    end
    CB --> CT --> E
    style C fill:#e6f4ea,stroke:#34a853
    style P fill:#fdecea,stroke:#ea4335
    style R fill:#e8f0fe,stroke:#4285f4
```

---

## 2. Project Structure

```
saga_trip_lab/
├── .venv/                              # Python virtual environment (optional, no packages needed)
├── Weekend_Trip_Saga_Lab_Guide.docx    # Original lab guide
├── trip_saga_lab.py                    # Complete saga implementation + demo (Scenarios A, B, C)
├── test_trip_saga.py                   # unittest suite: scenarios + 3 hands-on challenges
├── screenshots/
│   ├── lab_output.png                  # Output of trip_saga_lab.py
│   └── test_output.png                 # Output of the test suite
└── README.md
```

### Components in `trip_saga_lab.py`

| Component | Purpose |
|---|---|
| `TripContext` | Dataclass carrying `trip_id`, `correlation_id`, booking refs, and the `fail_cab` fault-injection flag |
| `IdempotencyRegistry` | Stores outcomes by key so retries / duplicate events never double-book or double-cancel |
| `book_*` / `cancel_*` | Forward and compensating handlers for Airline, Hotel, Cab |
| `book_concert_ticket` / `cannot_refund_concert` | Pivot step; its "compensation" raises `NonRefundablePivotError` |
| `BookingStep` + `TripSagaOrchestrator` | **Pattern A — Orchestration**: central coordinator, stack of completed steps, LIFO rollback |
| `BookingEvent` + `TripEventBus` + `build_choreographed_trip` | **Pattern B — Choreography**: decoupled pub/sub subscribers, no coordinator |

---

## 3. What We Did (Step by Step)

| Step | Action | Result |
|---|---|---|
| 1 | Created workspace `saga_trip_lab`, a `.venv`, and files `trip_saga_lab.py`, `test_trip_saga.py` | Python 3.12.3, no third-party packages |
| 2 | Built `TripContext` and `IdempotencyRegistry` | Shared state + dedup store |
| 3 | Implemented forward/compensating handlers for all 4 services, with `fail_cab` fault injection and the pivot guard | Cab can be forced to fail after Flight + Hotel |
| 4 | Wired `TripSagaOrchestrator` | Sequential execution, LIFO compensation |
| 5 | Wired `TripEventBus` choreography | Event chain with compensating events |
| 6 | Ran `python3 trip_saga_lab.py` | Scenarios A, B, C produce expected output |
| — | Wrote `test_trip_saga.py` covering all scenarios **and the 3 participant challenges** | 9/9 tests pass |

**Issue found & fixed:** the code copied from the guide was missing its entry point, so the script ran silently with no output. Added:

```python
if __name__ == "__main__":
    asyncio.run(main())
```

---

## 4. Setup & Run Commands

```bash
# Step 1 — Workspace
mkdir -p saga_trip_lab && cd saga_trip_lab
touch trip_saga_lab.py test_trip_saga.py
python3 --version            # 3.10+ required (3.12+ recommended)

# Optional virtual environment (no packages to install)
python3 -m venv .venv
source .venv/bin/activate

# Step 6 — Run the three scenarios
python3 trip_saga_lab.py

# Run the test suite (scenarios + challenges)
python3 test_trip_saga.py
# or
python3 -m unittest -v test_trip_saga
```

---

## 5. Flowcharts

### 5.1 Pattern A — Orchestration (Central Travel Agent)

```mermaid
flowchart TD
    S([Start Saga]) --> L{Next step?}
    L -- yes --> K{"Idempotency key<br/>trip_id:step:FORWARD<br/>already recorded?"}
    K -- yes --> RC[Restore cached result<br/>push step on stack] --> L
    K -- no --> X[Run forward action]
    X -- success --> REC[Record success<br/>push step on stack] --> L
    X -- exception --> FR[Set failure_reason<br/>status = COMPENSATING]
    FR --> POP{Stack empty?}
    POP -- no --> CK{"trip_id:step:COMPENSATE<br/>already recorded?"}
    CK -- yes --> POP
    CK -- no --> CMP[Run compensation<br/>pop step LIFO] --> POP
    POP -- yes --> RB([status = ROLLED_BACK])
    L -- no more steps --> OK([status = COMPLETED])
```

### 5.2 Scenario A — Orchestration with Cab Failure

```mermaid
sequenceDiagram
    participant O as Orchestrator
    participant A as Airline
    participant H as Hotel
    participant C as Cab
    participant T as Concert (Pivot)
    O->>A: book_flight
    A-->>O: FLT-xxxx ✅
    O->>H: book_hotel
    H-->>O: HTL-xxxx ✅
    O->>C: book_cab
    C--xO: ❌ No cabs available at Goa airport
    Note over O: Rollback in LIFO order
    O->>H: cancel_hotel (refund ₹8,000)
    O->>A: cancel_flight (refund ₹6,000)
    Note over T: Never called — ₹3,500 safe
```

### 5.3 Pattern B — Choreography (Event Bus, No Coordinator)

```mermaid
flowchart LR
    TR([TripRequested]) --> FB[FlightBooked]
    FB --> HB[HotelBooked]
    HB -->|cab OK| CBK[CabBooked] --> CON([ConcertBooked<br/>PIVOT])
    HB -->|cab fails| CBF[CabBookingFailed]
    CBF --> HC[HotelCancelled] --> FC([FlightCancelled])
    style CBF fill:#fdecea,stroke:#ea4335
    style HC fill:#f3e8fd,stroke:#a142f4
    style FC fill:#f3e8fd,stroke:#a142f4
    style CON fill:#fff4e5,stroke:#fa7b17
```

Each subscriber only knows the event it listens to and the event it emits. The bus deduplicates by `event:{event_id}`, so redelivered events are ignored.

### 5.4 Challenge 1 — Why a Misplaced Pivot Is Dangerous

```mermaid
sequenceDiagram
    participant O as Orchestrator
    participant T as Concert (Pivot)
    participant A as Airline
    participant H as Hotel
    participant C as Cab
    O->>T: book_concert (FIRST — wrong!)
    T-->>O: VIP-xxxx 💸 ₹3,500 charged
    O->>A: book_flight ✅
    O->>H: book_hotel ✅
    O->>C: book_cab ❌
    O->>H: cancel_hotel ✅
    O->>A: cancel_flight ✅
    O->>T: cannot_refund_concert
    T--xO: NonRefundablePivotError 💥
    Note over O,T: Saga stuck in COMPENSATING,<br/>₹3,500 permanently lost
```

---

## 6. Hands-On Challenges (Automated in `test_trip_saga.py`)

| Challenge | What Was Done | Verified Outcome |
|---|---|---|
| **1. Misplaced Pivot** | Moved `book_concert` to index 0 with `fail_cab=True` | `NonRefundablePivotError` raised, `concert_ref` still set, status stuck at `COMPENSATING` |
| **2. Retry Idempotency** | Called `orch.execute(ctx)` twice with the same context and registry | Every forward action executed exactly **once**; refs unchanged |
| **3. Map to NetPulse** | Renamed steps to `register_node`, `assign_probe_slot`, `enable_alert_rule`, `page_oncall_sre` | Saga `COMPLETED`; all `{trip_id}:{step}:FORWARD` keys recorded |

Additional tests: LIFO compensation order, choreography happy path, duplicate event dedup.

---

## 7. Output Screenshots

### `python3 trip_saga_lab.py` — Scenarios A, B, C

![Lab output](screenshots/lab_output.png)

- **A:** Cab fails → Hotel then Flight cancelled (LIFO) → `ROLLED_BACK`, concert never purchased.
- **B:** Event chain `TripRequested → FlightBooked → HotelBooked → CabBookingFailed → HotelCancelled → FlightCancelled`.
- **C:** All four steps succeed, crossing the pivot → `COMPLETED`.

### `python3 -m unittest -v test_trip_saga` — 9/9 Passing

![Test output](screenshots/test_output.png)

---

## 8. Key Takeaways

1. **No global rollback** across services — use compensating transactions in **reverse (LIFO)** order.
2. **Pivot placement matters** — irreversible steps go after every compensatable step.
3. **Idempotency keys** (`{trip_id}:{step}:FORWARD` / `:COMPENSATE`, `event:{event_id}`) make retries and redeliveries safe.
4. **Orchestration** gives a single place to see and control the flow; **Choreography** removes the coordinator but spreads the flow across subscribers.
