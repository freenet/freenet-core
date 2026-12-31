# Operations Module Architecture

## Overview

The Operations module implements state machines for all network transactions in Freenet. Each operation type follows a request-response pattern with timeout and retry handling.

**Operation types:**
- **CONNECT** - Establish peer connections
- **GET** - Retrieve contract state
- **PUT** - Store/publish contracts
- **UPDATE** - Propagate state changes
- **SUBSCRIBE** - Receive update notifications

## Architecture

```mermaid
flowchart TB
    subgraph Operations["Operations Module"]
        OpMgr["OpManager<br/>(state coordination)"]
        subgraph StateMachines["State Machines"]
            Connect["ConnectOp"]
            Get["GetOp"]
            Put["PutOp"]
            Update["UpdateOp"]
            Subscribe["SubscribeOp"]
        end
        Cleanup["GarbageCleanup<br/>(timeout handling)"]
    end

    subgraph External["External Components"]
        Node["Node Event Loop"]
        Network["Network Bridge"]
        Contracts["Contract Handler"]
        Ring["Ring/DHT"]
    end

    Node -->|"handle_op_request()"| OpMgr
    OpMgr --> StateMachines
    StateMachines -->|"routing"| Ring
    StateMachines -->|"contract ops"| Contracts
    StateMachines -->|"send/recv"| Network
    OpMgr --> Cleanup

    style Operations fill:#fdebd0,stroke:#d35400
    style External fill:#e3f2fd,stroke:#1976d2
```

## State Machine Pattern

Each operation follows the `Operation` trait:

```rust
pub trait Operation: Sized {
    type Message: InnerMessage;
    type Result;

    // Initialize from incoming message
    async fn load_or_init(
        op_manager: &OpManager,
        msg: &Self::Message,
        source_addr: Option<SocketAddr>,
    ) -> Result<OpInitialization<Self>, OpError>;

    // Process message and transition state
    fn process_message(
        self,
        conn_manager: &mut impl NetworkBridge,
        op_manager: &OpManager,
        input: &Self::Message,
    ) -> Result<OperationResult, OpError>;
}
```

**Code reference:** `crates/core/src/operations.rs:32-56`

## Operation Types

### GET Operation

**Purpose:** Retrieve current contract state from network

```mermaid
stateDiagram-v2
    [*] --> PrepareRequest
    PrepareRequest --> AwaitingResponse : send query
    AwaitingResponse --> AwaitingResponse : retry (up to 10)
    AwaitingResponse --> Finished : response received
    AwaitingResponse --> Finished : local fallback

    PrepareRequest : Initial state
    AwaitingResponse : Waiting for peer response
    Finished : Operation complete
```

**Key features:**
- Network-first strategy with local cache fallback
- MAX_RETRIES: 3 attempts (client-side peer advancement)
- Bootstrap fallback: with an empty ring (zero ring connections), peer
  selection falls back to a configured gateway over the transient
  transport connection instead of failing instantly with NotFound (#4361)

**Messages:**
- `GetMsg::Request` - Query for contract
- `GetMsg::Response` - Return contract state
- `GetMsg::RequestStreaming` / `ResponseStreaming` - Large payloads

**Code reference:** `crates/core/src/operations/get.rs`

### PUT Operation

**Purpose:** Store contract and initial state in the network

```mermaid
stateDiagram-v2
    [*] --> AwaitingResponse : driver emits Request
    AwaitingResponse --> Finished : acknowledgment received

    AwaitingResponse : contract, value, htl, subscribe flag;<br/>forwarding to peers
    Finished : stored successfully
```

**Note:** The originator driver
(`operations/put/op_ctx_task.rs::start_client_put`) constructs the
`Request` directly; there is no `PrepareRequest` state. Relay PUTs
(`start_relay_put` / `start_relay_put_streaming`) bubble the
upstream `Response` when the downstream ack arrives.

**Key features:**
- Hop-by-hop routing toward contract location
- Each node caches contract locally
- Optional subscription after PUT completes
- Streaming for payloads > 64KB

**Messages:**
- `PutMsg::Request` - Store contract
- `PutMsg::Response` - Acknowledgment
- Streaming variants for large payloads

**Subscription integration:**
- Async mode (default): subscription completes in background
- Blocking mode: PUT waits for subscription before responding

**Code reference:** `crates/core/src/operations/put.rs`

### UPDATE Operation

**Purpose:** Propagate state changes to subscribers

```mermaid
stateDiagram-v2
    [*] --> ReceivedRequest
    ReceivedRequest --> Broadcasting : state changed
    Broadcasting --> Finished : all subscribers notified

    ReceivedRequest : New state received
    Broadcasting : Notifying subscribers
    Finished : Update complete
```

**Key features:**
- Triggered by contract state changes
- Broadcasts to all active subscribers
- No retry logic (broadcast-based delivery)

**Trigger flow:**
1. Contract executor detects state change
2. Emits `BroadcastStateChange` event
3. UPDATE operation created and broadcast

**Code reference:** `crates/core/src/operations/update.rs`

### SUBSCRIBE Operation

**Purpose:** Receive notifications of contract state changes

```mermaid
stateDiagram-v2
    [*] --> PrepareRequest
    PrepareRequest --> AwaitingResponse : request subscription
    AwaitingResponse --> Completed : subscription accepted
    AwaitingResponse --> PrepareRequest : contract not found,<br/>trigger GET

    PrepareRequest : instance_id, is_renewal
    AwaitingResponse : waiting for peer
    Completed : receiving updates
```

**Key features:**
- Routes toward contract location
- Handles race condition: subscription before PUT
- 2-second timeout waiting for contract

**Race condition handling:**
```
SUBSCRIBE accepted, contract not held here
  → start a GET for the contract
  → wait until a GET or PUT stores it, at most 2s
  → if stored: complete subscription
```

**Code reference:** `crates/core/src/operations/subscribe.rs`

### CONNECT Operation

**Purpose:** Establish peer-to-peer connections

```mermaid
stateDiagram-v2
    [*] --> Request
    Request --> Request : forward (not at terminus)
    Request --> Response : accept (at terminus)
    Response --> [*] : connection established

    Request : routing toward target location
    Response : acceptor confirmed
```

**Key features:**
- Terminus acceptance: the peer that can't forward closer to the target accepts (or the request routes uphill if it declines), so the connection lands near where the joiner aimed
- NAT traversal via ObservedAddress message
- First relay discovers joiner's external IP

**Message flow:**
```
Joiner → Gateway → Relay → Acceptor
                          ↓
Joiner ← Gateway ← Relay ← ConnectResponse
     ↑
  ObservedAddress (NAT discovery)
```

**Acceptance criteria:**
1. Can forward to closer peer? → Forward (a relay within 0.05 of the target may also accept probabilistically)
2. At terminus but `should_accept` declines → route uphill (bounded by `uphill_budget`)
3. Address scope (#6378): a relay with a public address routes a public joiner only to neighbours it sees on public addresses, never forwards a joiner it sees on a private address (it accepts or rejects it itself), and refuses a private joiner address filled in by an upstream it sees on a public address. A rejected private joiner carries `JoinerOutOfScope`; a public joiner whose only hops the rule removed gets the ordinary topology reason. Under hairpin NAT a relay sees a peer behind its own router at a LAN address that only it can reach.

`should_accept`:
1. At max_connections → Reject (except nearest-neighbor lattice edges)
2. Below min_connections → Accept below 3 open connections, then probabilistically by Kleinberg gap score
3. Between limits → Kleinberg gap score fed through the `ConnectionEvaluator`

The joiner's choice of target location (own location early on, then log-distance gap
targeting) shapes the topology; see [ring/README.md](../ring/README.md#small-world-properties).

**Code reference:** `crates/core/src/operations/connect.rs`

## OpManager: Operation Coordination

The `OpManager` coordinates all operation state:

```mermaid
flowchart TB
    subgraph OpManager["OpManager"]
        subgraph Storage["Operation Storage (DashMap)"]
            ConnOps["connect: DashMap<Tx, ConnectOp>"]
            GetOps["get: DashMap<Tx, GetOp>"]
            PutOps["put: DashMap<Tx, PutOp>"]
            SubOps["subscribe: DashMap<Tx, SubscribeOp>"]
            UpdOps["update: DashMap<Tx, UpdateOp>"]
        end
        Completed["completed: DashSet<Tx>"]
        InProgress["under_progress: DashSet<Tx>"]
    end

    Push["push(tx, op)"] --> Storage
    Pop["pop(tx)"] --> Storage
    Complete["completed(tx)"] --> Completed

    style OpManager fill:#f8f9fa,stroke:#6c757d
```

**Key methods:**

| Method | Purpose |
|--------|---------|
| `push(tx, op)` | Store operation state |
| `pop(tx)` | Retrieve for processing |
| `completed(tx)` | Mark operation finished |
| `notify_op_change(msg, op)` | Fast path for state transitions |

**Code reference:** `crates/core/src/node/op_state_manager.rs:207-257`

## Transaction Tracking

Each operation has a unique `Transaction` identifier:

```rust
pub struct Transaction {
    id: Ulid,              // Unique ID (timestamp + randomness)
    parent: Option<Ulid>,  // Parent for sub-operations
}
```

**Transaction type encoding** (in ULID last byte):
- `0` = CONNECT
- `1` = PUT
- `2` = GET
- `3` = SUBSCRIBE
- `4` = UPDATE

**Lifecycle:**
```
Created → Pushed → Under Progress → Completed
                        ↓
              Garbage Cleanup (if timeout)
```

**Code reference:** `crates/core/src/message.rs:35-82`

## Sub-Operation Tracking

Composite operations (e.g., PUT spawning SUBSCRIBE) identify children
**structurally**, not via a central tracker. A child transaction is
created with `Transaction::new_child_of::<MsgType>(&parent_tx)`, which
sets the parent field at construction. `Transaction::is_sub_operation()`
returns `true` for any transaction with a parent set, with no DashMap
lookup required.

```mermaid
flowchart TB
    Parent["PUT Operation<br/>(parent)"]
    Child["SUBSCRIBE Operation<br/>(child via new_child_of)"]

    Parent -->|"spawns"| Child
    Child -->|"awaited inline OR fire-and-forget"| Done["Driver publishes<br/>HostResult on its own task"]

    style Parent fill:#d4edda,stroke:#28a745
    style Child fill:#cce5ff,stroke:#004085
```

Each driver owns its own outcome publication
(`HostResult::Ok` on success, `HostResult::Err` on timeout/error).
There is no central registry of pending children, no parent-parking
branch, and no GC parent-propagation block. Failure isolation is the
driver's responsibility.

**Code reference:** `Transaction::new_child_of` and
`Transaction::is_sub_operation` in `crates/core/src/message.rs`;
drivers in `crates/core/src/operations/{put,get,subscribe,update}/op_ctx_task.rs`.

## Error Handling

### OpError Variants

| Error | Cause | Handling |
|-------|-------|----------|
| `ConnError` | Network connection failed | Retry with backoff |
| `RingError` | DHT routing failed | Fall back to local |
| `ContractError` | Contract execution failed | Return to client |
| `InvalidStateTransition` | Unexpected message | Log and skip |
| `OpNotPresent` | Duplicate/late message | Ignore (benign) |
| `StreamCancelled` | Transfer interrupted | Abort operation |

### Timeout Handling

Operations have implicit TTL based on creation time:

```
1. Transaction created with timestamp
2. Garbage cleanup task runs every 5 seconds
3. Checks: elapsed >= OPERATION_TTL
4. If timed out: remove from storage, notify client
```

**Code reference:** `crates/core/src/node/op_state_manager.rs:938-1050`

## Critical Invariants

### Push-Before-Send

State must be persisted before sending messages:

```rust
// CORRECT ORDER:
op_manager.push(tx, updated_state).await?;  // 1. Save state
network_bridge.send(target, msg).await?;    // 2. Send message

// If reversed: fast response could arrive before state saved
```

**Why:** Prevents race condition where response arrives before state is stored.

### Visited Peers (Privacy-Preserving)

The `VisitedPeers` bloom filter tracks visited peers during GET/SUBSCRIBE/CONNECT.
Its measured false-positive rates (about 1 in 8,400 checks with 10 peers marked
now that `CHECK_REPAIRED_INDICES` is active, down from 1 in 3,700 before the
floor passed `REPAIRED_INDICES_MIN_VERSION` (`0.2.151`) at `0.2.157`) are in the
`VisitedPeers` docs, along with why they exceed the textbook rate for small sets
(#5994).

**Cross-release compatibility:** receivers recompute bit indices from the
transaction id, so every release must derive the same indices. Peers mark a
superset of the old indices and kept checking the old ones until the repaired
marking shipped (`REPAIRED_INDICES_SHIPPED_IN`) and the handshake floor
reached `REPAIRED_INDICES_MIN_VERSION` (confirmed when `min-compatible-version`
was raised to `0.2.157`).

**Privacy feature:** Hash keys derived from transaction ID, so same peer hashes differently in different transactions.

**Code reference:** `crates/core/src/operations/visited_peers.rs`

## Message Flow

### Request Processing

```mermaid
sequenceDiagram
    participant N as Node Event Loop
    participant O as OpManager
    participant SM as State Machine
    participant NB as Network Bridge

    N->>O: handle_op_request(msg)
    O->>SM: load_or_init(msg)
    SM->>SM: process_message(msg)
    SM->>O: OperationResult
    alt has return_msg
        O->>NB: send(target, msg)
    end
    alt state continues
        O->>O: push(tx, new_state)
    else state finished
        O->>O: completed(tx)
    end
```

### Streaming Support

Large payloads (> streaming_threshold) use streaming:

```mermaid
sequenceDiagram
    participant S as Sender
    participant F as Forwarder
    participant R as Receiver

    S->>F: RequestStreaming(metadata)
    S->>F: StreamData(chunk 1)
    F->>R: RequestStreaming(metadata)
    S->>F: StreamData(chunk 2)
    F->>R: StreamData(chunk 1)
    Note over F: "Piped streaming":<br/>forward while receiving
    S->>F: StreamData(chunk n)
    F->>R: StreamData(chunk 2)
    F->>R: StreamData(chunk n)
```

**Piped streaming:** Forwarders can forward data while still receiving, reducing latency.

**Code reference:** `crates/core/src/operations/put.rs:786-1024`

## Configuration

| Parameter | Default | Description |
|-----------|---------|-------------|
| `streaming_threshold` | 64 KB | Size threshold for streaming |
| `OPERATION_TTL` | configurable | Operation timeout |
| `MAX_RETRIES` | 3 | GET retry attempts |
| `MAX_BREADTH` | 3 | SUBSCRIBE parallel peer queries (subscribe.rs) |
| `CONTRACT_WAIT_TIMEOUT_MS` | 2000 | SUBSCRIBE wait for contract |

## Source Files

| File | Purpose |
|------|---------|
| `operations.rs` | Core traits and orchestration |
| `operations/connect.rs` | CONNECT state machine |
| `operations/get.rs` | GET state machine |
| `operations/put.rs` | PUT state machine |
| `operations/update.rs` | UPDATE state machine |
| `operations/subscribe.rs` | SUBSCRIBE state machine |
| `operations/visited_peers.rs` | Privacy-preserving bloom filter |
| `node/op_state_manager.rs` | OpManager implementation |
| `message.rs` | Transaction and message types |

## References

- [Ring/DHT Architecture](../ring/README.md) - Routing decisions
- [Transport Layer](../transport/README.md) - Network communication
- [Testing](../testing/README.md) - DST with operation validation
- [Event dispatch: targeted vs broadcast fan-out](../event-dispatch.md) -
  `SyncStateToPeer` (one peer) vs `BroadcastStateChange` (all subscribers),
  and why mixing them is a correctness + performance bug (#3791)
