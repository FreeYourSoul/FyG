# FyG architecture

This document records the current implementation, not a promise that every
planned platform backend exists. Update it when responsibilities, contracts, or
the implementation status change. The delivery plan is maintained separately
in `.junie/plans/policy-based-local-network.md` when available.

## Composition

```mermaid
graph TD
  App[Application] --> Node["node&lt;Store, Admission, Transports...&gt;"]
  Node --> Graph["network_state: links and capabilities"]
  Node --> Wire["wire frames and routing"]
  Node --> Admission[Application admission policy]
  Node --> Store[Storage policy]
  Node --> T1[Transport policy]
  Node --> T2[Other transport policies]
  Store --> Memory[memory_store]
  Store --> Rocks["rocksdb_store (optional)"]
  T1 --> Local["local_transport (Linux AF_UNIX)"]
  T2 -. future BLE adapter .-> BLE[BLE framing]
```

- `src/fyg/node.hpp` contains the templated routing, discovery, admission,
  service, and poll logic. Policies are selected at compile time and owned by
  the node; there is no type-erased routing core. Platform implementations may
  hide their own operating-system details.
- `transport.hpp`, `admission.hpp`, and `storage.hpp` define policy concepts.
  `memory_store.*` and the optional `rocksdb_store.*` implement storage; a
  batch write must be atomic. `limits.hpp` bounds node resources separately
  from storage limits.
- `identity.hpp`, `wire.*`, `network_state.*`, and `application.hpp` define
  identity, versioned frames, cached advertisements, and application results.
  The wire format uses network byte order. Event descriptors advertise types,
  not event instances or a publish/subscribe history.
- `ble_framing.*` provides the version-1 GATT UUIDs, characteristic compatibility
  validation, bounded fragmentation, a confirmation-driven outgoing FIFO, and
  per-connection, per-direction reassembly. Indication characteristics must not
  also advertise notifications, because some clients can otherwise choose the
  unconfirmed mode. These utilities are not a BLE transport. Desktop BLE and
  ESP32 adapters, ESP-IDF and NVS remain pending.
- `local_transport.*` implements a Linux same-user process transport over
  nonblocking AF_UNIX stream sockets. It discovers bounded endpoint entries in
  a private directory, authenticates the connecting OS user with peer
  credentials, and exchanges length-prefixed ordered FyG frames. It is not
  available on Windows yet; the same-host API returns `unavailable` there.
- `detail/ble_callback_mailbox.hpp` is a private, bounded, multi-producer
  callback mailbox for future platform adapters. Overflow or allocation failure
  invalidates the queue, while closing it invalidates stale producer handles.
  It does not bound callbacks waiting in operating-system queues or validate
  connection generations; an adapter remains responsible for both.

## Lifecycle and network state

1. The application supplies a nonzero node ID and incarnation, valid resource
   limits, and policy instances. IDs must be unique. For a reused ID, the
   incarnation must increase across restarts: `network_state` rejects older
   incarnation values. The application must persist that counter or use a new
   identity; the storage policy does not create one automatically.
2. `start()` restores stored topology as stale, then starts the transports.
   A successful asynchronous transport start does not imply radio readiness.
   The application repeatedly calls `poll(now)` with a monotonic clock and
   processes both node errors and queued transport error events.
3. Transport discovery is separate from connection readiness. A transport
   reports `peer_connected` when it can send a handshake; before admission the
   link only permits the restricted handshake. The admission callback can
   complete asynchronously; pending decisions expire closed. Validator service
   metadata comes from fresh, already admitted direct peers, not the candidate.
4. Admitted peers exchange versioned link and capability advertisements.
   `network_state` tracks sequence and incarnation per origin, suppresses old
   updates, and expires freshness independently for links and capabilities.
   Stored data is last-known data, never proof that a link is currently live.
   `available_events()` exposes freshness and incompleteness indicators; those
   indicators cannot prove the absence of an unknown partition or peer.
5. Addressed messages prefer direct accepted links and otherwise use the local
   graph for multi-hop routes. A destination runtime acknowledges receipt, not
   application processing. On failure, deadline- and hop-bounded probes provide
   observations alongside the last-known route; an unobserved failure stays
   unknown. Lost acknowledgements may leave delivery uncertain. Services use the
   same routing machinery and asynchronous request/response handlers.
6. `stop()` stops transports, marks topology stale, and completes outstanding
   sends and invocations as uncertain. Admission and service callbacks may
   complete on another thread, but node processing happens during `poll()`;
   applications should serialize operations on a node unless documented otherwise.

## Discovery and request protocol

This example shows A joining B, which is already connected to C. Arrows between
nodes represent logical FyG frames carried by their transport policies; the
send, service, and failure examples are independent. Each application must keep
polling its node to process transport events, callbacks, and deadlines.

```mermaid
sequenceDiagram
    actor App as Application A
    participant A as Node A
    participant PA as Admission A
    participant T as Transport policies
    participant B as Node B
    participant PB as Admission B
    participant C as Node C
    participant H as Service handler C

    Note over B,C: B and C already have an admitted link.
    T-->>A: peer_discovered(endpoint B), if reported
    Note over A: Discovery alone does not start admission.
    T-->>A: peer_connected(endpoint B)
    T-->>B: peer_connected(endpoint A)
    A->>B: hello (claimed ID)
    B->>A: hello (claimed ID)
    A->>PA: async_evaluate(candidate B, callback)
    B->>PB: async_evaluate(candidate A, callback)
    PA-->>A: accept
    A->>B: link_state and capability_state
    Note over B: Non-hello frames are ignored until B admits A.
    PB-->>B: accept
    B->>A: link_state and capability_state
    A->>B: own snapshots in response to fresh updates
    B->>C: relay A's updates and advertise B's state
    C->>B: C's fresh snapshots
    B->>A: relay C's updates
    Note over A,C: Advertisements are versioned, deduplicated and hop-bounded.

    App->>A: available_events()
    A-->>App: local catalog and freshness indicators
    Note over App,A: No network lookup is sent for this call.

    opt Addressed message: successful example
        App->>A: send(C, bytes, deadline)
        A->>B: routed_message
        A-->>App: pending future
        B->>C: routed_message
        C->>C: enqueue for take_received_messages()
        C->>B: delivery_ack (delivered)
        B->>A: delivery_ack
        A-->>App: future ready (delivered)
        Note over App,C: The acknowledgement is runtime receipt, not application processing.
    end

    opt Service invocation: successful example
        App->>A: invoke(C, name, version, request, deadline)
        A->>B: service_request
        A-->>App: pending future
        B->>C: service_request
        C->>H: invoke registered handler
        H-->>C: completion callback (may be asynchronous)
        C->>B: service_response (status, bytes)
        B->>A: service_response
        A-->>App: future ready (delivery and service status)
        Note over A,C: Service requests do not use delivery_ack.
    end

    opt Independent example: no acknowledgement arrives
        App->>A: send(C, bytes, deadline)
        A->>B: routed_message
        A-->>App: pending future
        Note over A,C: The message or its acknowledgement may be lost.
        A->>B: location_probe (bounded flood)
        B-->>A: location_probe_response (observation)
        A-->>App: future ready (uncertain delivery, diagnostics)
    end
```

Each side makes its own admission decision; rejection or timeout leaves that
side unadmitted and is not a wire-level acceptance or rejection message. A
`hello` claims an identity but does not authenticate it. On a newly applied
advertisement, a node sends its **own** snapshots to the ingress neighbor,
not its entire cached graph. Advertisements can expire or be lost, and the
catalog's stale/incomplete indicators cannot prove the absence of an unknown
peer or partition.

Relays choose their next hop from their current local graph; replies need not
follow the original path. A service response has a separate service status
(for example, `not_found`) and is not a `delivery_ack`. On a known route
failure, or when a deadline approaches without an acknowledgement or response,
the origin can probe admitted peers. The result combines the last-known route
and bounded observations; an unobserved failure location remains unknown.
There is no automatic message retry, and a lost acknowledgement leaves delivery
uncertain. The Linux same-host transport carries these frames between local
processes; BLE and ESP32 adapters remain unimplemented.

## Linux local-process transport

`fyg::local_transport` creates one filesystem AF_UNIX listener per process and
automatically scans a shared per-user discovery directory from `poll()`. With
no configured directory, it uses `$XDG_RUNTIME_DIR/fyg`, falling back to
`/tmp/fyg-<uid>`. The final directory must be owned by the current user and have
no group/other permissions; endpoint socket files are also restricted to that
user. Linux `SO_PEERCRED` is checked on accepted connections. Stale socket files
whose recorded PID no longer exists are removed only after checking the socket
type, owner, and inode. Normal shutdown removes its own socket entry.

Each endpoint has a random transport-local ID. A deterministic ID ordering
chooses one connection initiator, avoiding duplicate links when both processes
discover each other. The transport exchanges a fixed internal preface before
reporting `peer_connected`; complete frames then use a 32-bit network-order
length followed by the unchanged FyG wire bytes. Writes are FIFO and partial
reads/writes are retained across polls. Discovery work per poll, peers, queued
events, outgoing frames/bytes, frame sizes, and handshake duration are bounded
by `local_transport_options`. Queue saturation returns `backpressure`; malformed
or lost links are closed and reported as disconnections.

The directory and peer credential checks limit access to the same OS user, but
they do not authenticate node IDs or authorize a peer for the application.
Admission still runs after the ordinary FyG `hello` exchange. This adapter is
Linux-only today; Windows same-host support and all Bluetooth backends remain
future work. `examples/local_process.cpp` and the process integration test
demonstrate capability propagation and service invocation without radio
hardware.

## Trust and resource boundaries

Discovery and claimed IDs are not authentication. An allowlist only has meaning
when the application can verify the identity, and validator-based admission
requires an already trusted route or an application-defined bootstrap strategy.
The library does not enforce a network-wide admission policy. Frame size, peers,
graph entries, queued events, hops, and deadlines are bounded; configure these
limits for the target and handle overflow, partitions, and stale snapshots.

## Desktop BLE implementation notes

- BlueZ's `StartNotify` can select notifications when both notifications and
  indications are offered. The version-1 service therefore requires an
  indication-only return characteristic. GDBus callbacks may accumulate before
  application processing: the private mailbox can bound submitted records, but
  an adapter still needs bounded native ingestion, explicit overflow handling,
  and safe cancellation across disconnect, stop, and restart.
- Windows BLE requires C++/WinRT, the Windows SDK, and `WindowsApp.lib`;
  packaged applications declare the `bluetooth` capability. Radio role support
  must be checked at runtime. Microsoft's [GATT client guide](https://learn.microsoft.com/en-us/windows/apps/develop/devices-sensors/gatt-client)
  notes that `FromIdAsync` runs on a UI thread and a connection attempt cannot
  be canceled; creating a device object alone does not establish a connection.
  No Windows SDK or BLE interoperability hardware was available for verification.
- BlueZ's [per-client server indication handling](https://github.com/bluez/bluez/issues/1452)
  has reported multi-peer issues; validate the supported BlueZ versions and
  connection lifecycle on real devices before claiming interoperability.

## Build and verification map

`src/CMakeLists.txt` defines `fyg::fyg`, C++26, sources, the installed
public-header file set, and `fyg_local_example`. `FYG_ENABLE_ROCKSDB` controls
desktop database dependencies and installed-package resolution. `tests/CMakeLists.txt`
registers individual Catch2 cases and the runnable quickstart with CTest.
`tests/network_core_test.cpp` simulates the A–B–C/D–E network and failure
cases; `tests/ble_framing_test.cpp` checks framing without radio hardware.
`tests/ble_callback_mailbox_test.cpp` checks bounded callback handling and
cross-thread shutdown without platform BLE dependencies.
`tests/local_transport_test.cpp` checks Linux discovery, frame exchange,
resource limits, stale cleanup, reconnection, and multi-process node behavior.
`flake.nix` and `.nix/fyg.nix` define the Linux development and package inputs.