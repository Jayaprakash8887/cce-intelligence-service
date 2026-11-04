# Flow Diagrams

## Escalation flow (one scheduled tick)

```mermaid
flowchart LR
    T["Scheduled tick, every 5m\n(runs independently on EVERY pod—\nno leader gate, see below)"] --> EV["IngestionGapEvaluator\nreads max(received_at) from\ncollector-service's inbound_event_log\n(shared Postgres connection)"]
    EV --> CALC{"minutes since last\nsuccessful event >=\ntier 1's threshold?"}
    CALC -->|"no"| NOOPEN["healthy — no tracker\nneeded, nothing to escalate"]
    CALC -->|"yes"| T1["attemptTier(1):\nclaim/lock row, send tier 1\nif not already recorded\n(see 'one tier attempt' below)"]
    T1 --> LOOP{"for tier = 2..last:\nminutes since tier 1's\nopened_at >= this tier's\nthreshold?"}
    LOOP -->|"no"| STOP["stop — not yet time\nfor this tier, next tick\nre-checks"]
    LOOP -->|"yes"| TN["attemptTier(N):\nsame claim/lock/send,\nanchored to tier 1's\nopened_at, not the raw gap"]
    TN --> LOOP
    EV -->|"gap has collapsed,\nan ACTIVE tracker exists"| CLOSE["tracker.status = RESOLVED\ntracker.resolved_at = now()"]
```

```mermaid
flowchart LR
    CLAIM["begin transaction:\nINSERT ... ON CONFLICT DO NOTHING\nSELECT ... FOR UPDATE\n(blocks here if another pod\nis mid-send on this same row)"]
    CLAIM --> DECIDE{"this tier ><br/>tracker.current_tier?"}
    DECIDE -- "no" --> SILENT["no-op, commit —\nlock released immediately.\nRow still returned to caller\n(carries opened_at for later tiers)"]
    DECIDE -- "yes" --> SEND["render this tier's template\n+ dispatch via its one\nconfigured channel\n(still holding the row lock)"]
    SEND -->|"dispatch succeeded"| BUMP["UPDATE current_tier, last_notified_at\nCOMMIT — lock released"]
    SEND -->|"dispatch failed"| RETRY["ROLLBACK — lock released,\nnext tick (this pod or the\nother) retries this tier"]
```

**Step by step:**

1. Every 5 minutes, on every pod independently — there's no leader gate deciding who's allowed to run. For RI-63 there is one registered evaluator: `IngestionGapEvaluator`.
2. It computes minutes since the last successful transaction and compares against **tier 1's threshold only** — that's the only tier measured from the incident's true start. If not crossed, healthy, nothing to do.
3. If crossed, the engine always attempts tier 1 (claim/lock/send, per the "one tier attempt" flow above) — the evaluator having reported "unhealthy" already means tier 1's own condition is met.
4. **Every tier after that is measured differently**: not from the incident's start, but from tier 1's actual send time (`notification_tracker.opened_at`, returned by the tier 1 attempt regardless of whether it just sent or was already sent). For tier 2, then tier 3 in order: if `now - opened_at` hasn't reached that tier's configured threshold yet, stop for this tick — don't skip ahead, don't check later tiers early. If it has, attempt that tier the same way tier 1 was attempted.
5. Each tier attempt is its own claim-send-commit transaction, not one shared transaction for the whole catch-up sequence — so if tier 3 fails after tier 2 already succeeded this tick, tier 2's success stays committed rather than rolling back together with tier 3's failure.
6. On send: render that tier's template, dispatch via its one configured channel, still inside that tier's own transaction. Only on confirmed success does the engine update the tracker and commit — releasing the lock. On failure, rollback instead, releasing the lock just as fast; the failure surfaces as an SLF4J log line plus a `cce.opsalert.dispatch.failures` Micrometer counter, and the catch-up loop stops for this tick (next tick retries from wherever it left off).
7. Once `current_tier` reaches the last configured tier, escalation itself has nowhere further to go — there is no tier 4. Every later tick is a no-op for this catch-up sequence specifically, but not necessarily for the tracker as a whole: `attemptRepeat` runs right after this sequence every tick, independently re-checking "how long since `last_notified_at`" and — at the default `repeatIntervalMinutes` (1440, 24h) — resending the last tier's email once that interval has passed, indefinitely, for as long as the tracker stays `ACTIVE`. Its own claim-send-commit transaction, same shape as steps 5-6, just gated on elapsed time since the last send rather than on `current_tier` advancing (which it deliberately doesn't, here — see api-reference.md's "Operational controls" for why reusing this sequence's own tier-attempt logic doesn't work for a repeat). Only with `CCE_OPSALERT_REPEAT_INTERVAL_MINUTES` explicitly set to `<= 0` does this step become an unconditional no-op, matching the pre-repeat behavior.
8. The moment the gap collapses, the tracker closes. The next time the gap crosses tier 1's threshold, it's a new `reference_key`, a new tracker row, and the ladder restarts — including a fresh `opened_at` for tiers 2+ to anchor against.

**Why tiers 2+ aren't measured from the incident's start:** the PRD's own wording is explicit about this — "24 hours after **this alert**", "48 hours after **the initial technical alert**" — both phrased relative to when tier 1 was actually sent, not relative to when the outage technically began (which is usually a few hours earlier, exactly tier 1's own threshold). Measuring tiers 2+ from the incident start instead would make every later tier fire earlier than intended by roughly tier 1's own delay — a real, if modest, discrepancy from the specified escalation timing, not a rounding error.

## Incident lifecycle

```mermaid
stateDiagram-v2
    [*] --> ACTIVE : gap crosses tier 1's threshold\nfor the first time (tracker created,\ntier 1 sent)
    ACTIVE --> ACTIVE : gap crosses the NEXT\nconfigured tier's threshold\n(that tier sent)
    ACTIVE --> ACTIVE : gap still above current tier's\nthreshold, no NEW tier crossed\n(no-op, no send)
    ACTIVE --> RESOLVED : a successful transaction\nlands — gap collapses
    RESOLVED --> [*] : terminal — this tracker\nis never reopened
    [*] --> ACTIVE : next time the threshold is\ncrossed again = a brand-new tracker
```

Rules, stated exactly:

- **Opens** the instant the gap first exceeds tier 1's threshold — tier 1 is sent at creation, not on a later tick.
- **Escalates** each time `now - tracker.opened_at` (tier 1's actual send time) reaches the *next* configured tier's threshold. If the poller missed a window and enough time has passed to cross two tiers by the next check, they catch up in order in the same tick — nobody is skipped because of a monitoring gap. Note this is a different clock than the one that opened the incident: tier 1 is anchored to the last successful transaction; every tier after it is anchored to tier 1's own send time instead (see flow-diagrams.md's "why tiers 2+ aren't measured from the incident's start").
- **Goes silent** on any tick where `now - opened_at` is still above the *current* tier's threshold but hasn't reached the next one — including every tick after the last configured tier, forever, until resolution. Unconditional, not a repeat-interval approximation.
- **Closes** the instant an evaluator reports recovery for a tracker that's `ACTIVE` — *or* the instant a tick notices the active tracker's `reference_key` no longer matches the current occurrence (see "Missed recovery" below); permanently historical afterward either way — never reopened, never re-escalated.
- **Resets** by creating a brand-new tracker row on the next occurrence (a different `reference_key`), not by rewinding the closed one.

## Missed recovery between two polls

The "closes on recovery" rule above depends on some tick actually observing the healthy moment. If the gap fully recovers *and* breaks again between two consecutive polls — a recovery blip shorter than `poll-interval-ms` — no tick ever sees "healthy" in between, so `closeActive` (which only runs on that path) never fires. Left unhandled, that tracker stays `ACTIVE` forever: orphaned, still escalating on its *original* schedule against data that's no longer accurate, while a second, independent tracker gets created for the new occurrence — two trackers double-escalating one alert type instead of one.

`NotificationTrackerRepository.closeStale` closes this gap: every tick, before claiming or creating anything, the engine checks whether the currently `ACTIVE` tracker's `reference_key` still matches what the evaluator just computed *this* tick. A mismatch is proof the underlying data changed without ever being observed as healthy — so that tracker is resolved immediately, before a fresh one (anchored to the current `reference_key`) is claimed or created. Cheap and a no-op in the overwhelmingly common case where they already match.

Verified with a worked example: an active tracker was manually pinned to a `reference_key` that no longer matched real data. The next tick logged, in order:

```
opsalert: INGESTION_GAP — closed 1 stale tracker(s) whose occurrence no longer matches current data
opsalert: sent INGESTION_GAP tier 1 to ... — subject: "..."
```

— the stale row flipped to `RESOLVED`, and a new tracker (fresh `incident_id`, correctly anchored `opened_at`) opened and sent tier 1, all in the same tick.

## Concurrency safety — row-level locking, worked example

```mermaid
sequenceDiagram
    participant P1 as Pod 1
    participant P2 as Pod 2
    participant PG as Postgres (notification_tracker row)
    P1->>PG: BEGIN; INSERT ... ON CONFLICT DO NOTHING; SELECT ... FOR UPDATE
    PG-->>P1: row locked (uncontended)
    P2->>PG: BEGIN; INSERT ... ON CONFLICT DO NOTHING; SELECT ... FOR UPDATE
    Note over P2: blocks — P1 holds this row
    P1->>P1: dispatch email (tier N)
    P1->>PG: UPDATE current_tier=N; COMMIT
    Note over PG: lock released
    PG-->>P2: SELECT ... FOR UPDATE unblocks,\nsees current_tier already = N
    Note over P2: no-op, commit, done — never sent
```

**Why this is enough on its own:** the only thing that could break it is two pods locking *different* rows for what should be the same incident — and that can't happen. `reference_key` isn't independently chosen by each pod; it's `MAX(received_at)` read from one shared Postgres table, and under `READ COMMITTED` isolation, two reads with no intervening write return the identical value. Since "the incident is still open" means no new successful transaction has landed, `reference_key` is invariant for the entire lifetime of one incident — every pod, every tick, computes the same value. The only way it could differ is a new event landing in the split second between two reads — which isn't two pods disagreeing about an ongoing incident, it's the incident resolving right then (worst case: one legitimate-at-the-time tier email during that handoff).

**The one thing this makes load-bearing:** the transaction is held open across the dispatch call. If the SMTP host hangs (e.g. a firewall silently drops packets instead of rejecting the connection) without a bounded timeout configured, that hang holds the row lock — and the pooled connection backing it — for as long as it lasts, blocking any other pod's tick on the same row and risking a false "possible connection leak" warning from HikariCP. `EmailDispatcher`'s mail sender must have a bounded connection/read timeout (see developer-setup.md / deployment-guide.md) — with one configured, the same hang fails fast, rolls back within that window, and the next tick just retries.

## Alternative not used here: leader election

A leader-election approach (a PostgreSQL session-level advisory lock on a dedicated connection, gating the entire scheduled tick rather than one row — the same pattern `cce-scheduler-service` runs in production) was evaluated and is a legitimate option in a different context: pick it instead if holding a transaction open across the SMTP call is unacceptable, or if the engine is expected to grow heavier per-tick work where gating a whole run is simpler than reasoning about many concurrent row-level transactions. Not used here because it protects at a coarser grain than necessary (the whole job, instead of just the rows actually contended) and doesn't scale down as more alert types are added the way row-locking does.


---

<!-- Merged from branch demo (2.0 delivery pipeline). TODO: consolidate with the RI-63 sections above. -->

# Flow Diagrams

> **CCE Intelligence Service** — Visual representation of core processing flows  
> All diagrams use [Mermaid](https://mermaid.js.org/) syntax.

---

## Table of Contents

1. [End-to-End Intelligence Pipeline](#1-end-to-end-intelligence-pipeline)
2. [Trigger Processing Sequence](#2-trigger-processing-sequence)
3. [Destination Routing](#3-destination-routing)
4. [Action Dispatch & Webhook Delivery](#4-action-dispatch--webhook-delivery)
5. [Intelligence Delivery Lifecycle](#5-delivery-run-lifecycle)
6. [Retry & Error Handling](#6-retry--error-handling)
7. [REST API Flows](#7-rest-api-flows)

---

## 1. End-to-End Intelligence Pipeline

High-level data flow from Compliance Service trigger through to Receiver Adaptor delivery. The Compliance Service handles all condition evaluation and publishes a **self-contained** trigger event; this service is purely a routing and delivery engine with **zero Compliance table reads** on the hot path.

```mermaid
flowchart LR
    CS[Compliance Service] -->|IntelligenceTriggerEvent<br/>self-contained fat event| K[Kafka<br/>cce.intelligence.triggers]
    K -->|consume| IC[Intelligence<br/>Consumer]
    IC --> IE[Intelligence<br/>Engine]
    IE --> DR[Destination<br/>Router]
    DR --> FB[FHIR Payload<br/>Builder]
    FB --> AD[Action<br/>Dispatcher]
    AD -->|HTTP POST| RA1[Receiver<br/>Adaptor]

    subgraph Intelligence Service
        IC
        IE
        FB
        DR
        AD
    end

    subgraph External
        RA1
    end

    DR -.->|read destination_adaptor_mapping| DB[(PostgreSQL)]
    AD -.->|write intelligence_delivery| DB
```

---

## 2. Trigger Processing Sequence

Detailed sequence diagram showing the interaction between components when processing an intelligence trigger. The trigger event is self-contained — no Compliance table lookups needed.

```mermaid
sequenceDiagram
    participant Kafka as Kafka (cce.intelligence.triggers)
    participant Consumer as IntelligenceTriggerConsumer
    participant Engine as IntelligenceEngine
    participant DB as PostgreSQL
    participant Builder as FhirPayloadBuilder
    participant Router as DestinationRouter
    participant Dispatcher as ActionDispatcher
    participant Webhook as Receiver Adaptor

    Kafka->>Consumer: IntelligenceTriggerEvent (fat event)
    Consumer->>Engine: processTrigger(event)

    Note over Engine,DB: Step 1 — Idempotency Check
    Engine->>DB: findExistingDelivery(intelligenceEventId, mappingId)
    DB-->>Engine: existing delivery or null

    alt Already delivered
        Engine-->>Consumer: return early (no-op)
    end

    Note over Engine,Router: Step 2 — Resolve Destination
    Engine->>Router: resolveAdaptor(intelligenceDestination)
    Router->>DB: query destination_adaptor_mapping<br/>WHERE destination = :destination<br/>AND status = 'ACTIVE'
    DB-->>Router: DestinationAdaptorMapping + ReceiverAdaptor
    Router-->>Engine: ReceiverAdaptor (or null if no mapping)

    alt No mapping found
        Engine->>DB: save(IntelligenceDelivery [FAILED] - no active mapping)
        Engine-->>Consumer: processing complete
    end

    Note over Engine,Dispatcher: Step 3 — Deliver
    Engine->>DB: save(IntelligenceDelivery [PENDING])
    Engine->>Builder: build(triggerEvent, intelligenceDeliveryId)
    Builder-->>Engine: FHIR CommunicationRequest / Task / ServiceRequest passthrough
    Engine->>Dispatcher: dispatch(intelligenceDelivery, fhirPayload, adaptor)
    Dispatcher->>DB: update(IntelligenceDelivery [EXECUTING])
    Dispatcher->>Webhook: HTTP POST (FHIR payload)
    Webhook-->>Dispatcher: 200 OK
    Dispatcher->>DB: update(IntelligenceDelivery [DELIVERED])

    Engine-->>Consumer: processing complete
    Consumer->>Kafka: acknowledge
```

---

## 3. Destination Routing

How the Intelligence Service resolves which Receiver Adaptor should receive a delivery for a given intelligence destination. Each destination maps to exactly one adaptor (1:1 mapping).

```mermaid
flowchart TD
    ACTION["Trigger received<br/>intelligenceDestination = 'supervisor'"] --> QUERY["Query destination_adaptor_mapping<br/>WHERE destination = 'supervisor'<br/>AND status = 'ACTIVE'"]
    QUERY --> JOIN["JOIN receiver_adaptor<br/>WHERE status = 'ACTIVE'"]
    JOIN --> RESULT{Mapping found?}

    RESULT -->|No| FAIL["Create IntelligenceDelivery<br/>status = FAILED<br/>error = 'No active mapping for destination'"]
    RESULT -->|Yes| DELIVER["Create IntelligenceDelivery<br/>→ Build FHIR Payload<br/>→ Dispatch to Receiver Adaptor"]

    DELIVER --> DISPATCH["Dispatch webhook"]
```

### Destination Routing Example

```mermaid
flowchart TD
    subgraph "Trigger Events (from Compliance Service)"
        T1["intelligenceDestination: supervisor"]
        T2["intelligenceDestination: patient-reminder"]
        T3["intelligenceDestination: lab-coordinator"]
    end

    subgraph "Destination Adaptor Mappings"
        M1["supervisor → CHW Lead SMS Gateway"]
        M2["patient-reminder → WhatsApp Bot Adaptor"]
        M3["lab-coordinator → Lab Coordinator Dashboard"]
    end

    subgraph "Receiver Adaptors"
        A1["CHW Lead SMS Gateway"]
        A2["WhatsApp Bot Adaptor"]
        A3["Lab Coordinator Dashboard"]
    end

    T1 --> M1 --> A1
    T2 --> M2 --> A2
    T3 --> M3 --> A3
```

---

## 4. Action Dispatch & Webhook Delivery

How the Intelligence Service delivers an action to each subscribed Receiver Adaptor via webhook.

```mermaid
sequenceDiagram
    participant Dispatcher as ActionDispatcher
    participant DB as PostgreSQL
    participant Adaptor as Receiver Adaptor (Webhook)
    participant Audit as IntelligenceDeliveryAuditService

    Dispatcher->>DB: update IntelligenceDelivery status=EXECUTING
    Dispatcher->>Audit: log(DISPATCHED, adaptorName, definition.address)

    Dispatcher->>Adaptor: HTTP POST definition.address
    Note right of Adaptor: Headers:<br/>Content-Type: application/fhir+json<br/>X-CCE-Intelligence-Delivery-Id: {runId}<br/>X-CCE-Intelligence-Event-Id: {intelligenceEventId}<br/>X-CCE-Signature-256: HMAC-SHA256 (if configured)<br/>+ adaptor auth headers from config

    alt HTTP 2xx
        Adaptor-->>Dispatcher: 200 OK
        Dispatcher->>DB: update IntelligenceDelivery status=DELIVERED, delivered_at=now()
        Dispatcher->>Audit: log(DELIVERED, httpStatus=200)
    else HTTP 4xx (non-retryable)
        Adaptor-->>Dispatcher: 400/401/403/404
        Dispatcher->>DB: update IntelligenceDelivery status=FAILED
        Dispatcher->>Audit: log(FAILED, httpStatus, "non-retryable")
    else HTTP 5xx / timeout (retryable)
        Adaptor-->>Dispatcher: 500/503/timeout
        Dispatcher->>Dispatcher: retry (see Retry Flow)
    end
```

### Webhook Payload — FHIR Resource Generation

```mermaid
flowchart LR
    TE["TriggerEvent fields<br/>actionType, severity, intelligenceDestination,<br/>subject, eventPayload, etc."] --> FB[FhirPayloadBuilder]
    DRI["IntelligenceDelivery ID"] --> FB
    AT{"ActionType?"} --> FB
    FB -->|CommunicationRequest| CR["FHIR CommunicationRequest"]
    FB -->|Task| TK["FHIR Task"]
    FB -->|"ServiceRequest + eventPayload"| PT["Passthrough:<br/>Original eventPayload as-is"]
    FB -->|"ServiceRequest (no eventPayload)"| SR["FHIR ServiceRequest (built)"]
    CR --> H[HTTP POST Body]
    TK --> H
    PT --> H
    SR --> H

    subgraph "HTTP POST to Receiver Adaptor"
        H
        Headers["Headers:<br/>Content-Type: application/fhir+json<br/>X-CCE-Intelligence-Delivery-Id<br/>X-CCE-Intelligence-Event-Id<br/>X-CCE-Signature-256 (if webhookSecret configured)<br/>+ adaptor.config authHeader + customHeaders"]
    end
```

---

## 5. Intelligence Delivery Lifecycle

State machine for `intelligence_delivery.status` — all valid transitions.

```mermaid
stateDiagram-v2
    [*] --> PENDING : Created by engine

    PENDING --> EXECUTING : Dispatched to adaptor
    PENDING --> CANCELLED : Cancelled via API

    EXECUTING --> DELIVERED : HTTP 2xx received
    EXECUTING --> FAILED : Max retries exceeded or non-retryable error

    FAILED --> CANCELLED : Cancelled via API

    DELIVERED --> [*]
    CANCELLED --> [*]

    note right of PENDING
        IntelligenceDelivery created,
        awaiting dispatch
    end note

    note right of EXECUTING
        Webhook call in progress
        (possibly retrying)
    end note

    note right of DELIVERED
        Terminal state.
        Successfully delivered.
    end note

    note right of FAILED
        Terminal state.
        Can be cancelled.
    end note
```

---

## 6. Retry & Error Handling

### 6.1 Webhook Delivery Retry

```mermaid
flowchart TD
    A[HTTP POST to Receiver Adaptor] --> B{Response?}

    B -->|2xx| C[DELIVERED]
    B -->|4xx| D[FAILED<br/>Non-retryable]
    B -->|5xx / Timeout| E{attempt < maxRetries?}

    E -->|Yes| F[Wait retryIntervalMs<br/>default: 2000ms]
    F --> G[Increment attempt_count]
    G --> H[Log: RETRIED audit event]
    H --> A

    E -->|No| I[FAILED<br/>Max retries exceeded]

    subgraph Retry Config
        direction LR
        RC1["maxRetries = 3"]
        RC2["retryInterval = 2000ms"]
        RC3["retryable: 5xx, timeout"]
        RC4["non-retryable: 4xx"]
    end
```

### 6.2 Kafka Consumer Error Handling

```mermaid
flowchart TD
    A[Receive IntelligenceTriggerEvent] --> B{Deserialize OK?}

    B -->|No| C["Send to DLQ<br/>cce.intelligence.triggers.dlq"]
    B -->|Yes| D{Process trigger}

    D -->|Success| E[Acknowledge record]
    D -->|Transient error| F{Retry count < 3?}
    F -->|Yes| G[Retry with backoff]
    G --> D
    F -->|No| H["Send to DLQ<br/>cce.intelligence.triggers.dlq"]

    C --> J[Alert ops:<br/>cce.intelligence.consumer.errors++]
    H --> J
```

---

## 7. REST API Flows

### 7.1 Create Destination Adaptor Mapping

```mermaid
sequenceDiagram
    participant Client
    participant Controller as DestinationAdaptorMappingController
    participant Service as DestinationAdaptorMappingService
    participant DB as PostgreSQL

    Client->>Controller: POST /v1/destination-adaptor-mappings
    Controller->>Controller: Validate request body
    alt Validation failed
        Controller-->>Client: 400 Bad Request
    end

    Controller->>Service: create(dto)

    Service->>DB: existsById(receiverAdaptorId)
    alt Adaptor not found
        Service-->>Controller: NotFoundException
        Controller-->>Client: 404 Not Found
    end

    Service->>DB: existsByDestination(destination)
    alt Destination already mapped
        Service-->>Controller: ConflictException
        Controller-->>Client: 409 Conflict (destination is unique)
    end

    Service->>DB: save(DestinationAdaptorMapping)
    DB-->>Service: saved entity
    Service-->>Controller: DestinationAdaptorMappingDto
    Controller-->>Client: 201 Created
```

### 7.2 Cancel Intelligence Delivery

```mermaid
sequenceDiagram
    participant Client
    participant Controller as IntelligenceDeliveryController
    participant Service as IntelligenceDeliveryService
    participant DB as PostgreSQL
    participant Audit as IntelligenceDeliveryAuditService

    Client->>Controller: POST /v1/intelligence-deliveries/{id}/cancel
    Controller->>Service: cancel(id)
    Service->>DB: findById(id)
    alt Not found
        Service-->>Controller: NotFoundException
        Controller-->>Client: 404 Not Found
    end

    Service->>Service: validate status in {PENDING, FAILED}
    alt Invalid status
        Service-->>Controller: UnprocessableEntityException
        Controller-->>Client: 422 Unprocessable Entity
    end

    Service->>DB: update status=CANCELLED
    Service->>Audit: log(CANCELLED, actor=requestUser)
    Service-->>Controller: IntelligenceDeliveryDto
    Controller-->>Client: 200 OK
```

### 7.3 Delete Receiver Adaptor

```mermaid
sequenceDiagram
    participant Client
    participant Controller as ReceiverAdaptorController
    participant Service as ReceiverAdaptorService
    participant DB as PostgreSQL

    Client->>Controller: DELETE /v1/receiver-adaptors/{id}
    Controller->>Service: delete(id)
    Service->>DB: findById(id)
    alt Not found
        Service-->>Controller: NotFoundException
        Controller-->>Client: 404 Not Found
    end

    Service->>DB: existsActiveMappings(adaptorId)
    alt Active mappings exist
        Service-->>Controller: UnprocessableEntityException
        Controller-->>Client: 422 — Active destination-adaptor mappings reference this adaptor
    end

    Service->>DB: existsActiveIntelligenceDeliveries(adaptorId)
    alt Active intelligence deliveries exist
        Service-->>Controller: UnprocessableEntityException
        Controller-->>Client: 422 — Active intelligence deliveries reference this adaptor
    end

    Service->>DB: delete(adaptor)
    Controller-->>Client: 204 No Content
```
