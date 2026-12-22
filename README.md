# FyG

Fannout Yield Grid : a generic library to make different locally accessible entity interconnect

## Build and test

FyG provides a C++26 policy-based network core, bounded wire framing, an
in-memory key/value store, and an optional RocksDB store. Build with CMake
3.30 or newer and a compiler with C++26 support. The desktop RocksDB backend
is enabled by default and requires installed CMake packages for FiL, fmt, and
RocksDB; set `CMAKE_PREFIX_PATH` if they are not in the default search paths.
RocksDB builds using `liburing` also require its headers and library:

```sh
cmake -S . -B build
cmake --build build
ctest --test-dir build --output-on-failure
cmake --install build --prefix /path/to/install
```

Consumers can use `find_package(fyg CONFIG REQUIRED)` and link `fyg::fyg`.
To disable tests, configure with `-DBUILD_TESTING=OFF`.
Catch2 test cases are registered individually with CTest; the Nix development
shell includes Catch2 3.
To build the core without desktop database dependencies, configure with
`-DFYG_ENABLE_ROCKSDB=OFF`; this also omits `fyg::rocksdb_store` from the
public API for that build.

For a Debug or Release library build without test dependencies, use the
`debug` or `release` CMake preset (the default preset configuration enables
the RocksDB backend):

```sh
cmake --preset debug
cmake --build --preset debug
```

On Windows, run from a shell configured for your C++ compiler (for example,
a Visual Studio Developer Command Prompt).
To enable tests, install Catch2 3 and configure the preset with
`-DBUILD_TESTING=ON`.

## Policy foundation

Applications instantiate `fyg::node` with a storage policy, an asynchronous
admission policy, and one or more transport policies. All transport types are
selected at compile time. `fyg::memory_store` is always available;
`fyg::rocksdb_store` is available when `FYG_ENABLE_ROCKSDB` is enabled. Node
identity and resource ceilings are application-supplied, and `poll()` is
caller-driven and bounded. Transports establish links after discovery and emit
`peer_connected` only when they can accept a handshake; discovery alone does not
reserve a peer slot or trigger a send. Connected peers exchange only a restricted
hello before application admission; asynchronous admission timeouts fail closed.
Admission policies receive only fresh validator-service metadata from already
admitted direct peers, never from the candidate being considered. Accepted
peers propagate versioned link and capability state; expired and restored data
is retained as stale last-known state. `available_events()` returns the local
catalog snapshot with stale and incomplete indicators. `send()` acknowledges
receipt by the destination FyG runtime, not application processing; if an
acknowledgement is lost, delivery remains uncertain. Request/response services
use asynchronous handlers and the same bounded routing and diagnostic path.
The Linux same-host transport is available as `fyg::local_transport`.
Desktop BLE and ESP32-S3 BLE adapters remain follow-up milestones.

A successful transport `start()` can mean asynchronous startup was initiated,
not that every radio role is available. Inspect the events returned by each
successful `node::poll()` for `transport_event_kind::error`; the transport
index and error code identify failures such as denied permissions or an
unsupported role. A transport also reports a lost link separately as
`peer_disconnected` so the node can update its topology.

## Usage

[`examples/quickstart.cpp`](examples/quickstart.cpp) is a runnable two-node
simulation. It supplies its own transport and admits every peer **only for the
example**; neither its connections nor its claimed identities are authenticated.
It does not communicate between processes or use Bluetooth. With tests enabled:

```sh
cmake --build build --target fyg_quickstart
ctest --test-dir build -R '^fyg_quickstart$' --output-on-failure
```

The example's application code composes the policies, registers an event, and
polls both nodes. The following excerpt assumes the example's `a_identity`,
`b_identity`, endpoints, admission policy, and transport have been defined:

```cpp
fyg::node a {a_identity, {}, fyg::memory_store {}, example_admission {}, example_transport {a_endpoint}};
fyg::node b {b_identity, {}, fyg::memory_store {}, example_admission {}, example_transport {b_endpoint}};
const auto now = fyg::monotonic_time {};
if (!b.register_event({"temperature", "1", "schema/temp"}, now) || !a.start() || !b.start()) {
    return 1;
}

// After the transport reports connected links, poll both nodes regularly.
// drive() in the complete example also checks errors and advances the clock.
if (!drive(0, 40)) return 1;
const auto catalog = a.available_events(); // Check may_be_stale and may_be_incomplete.
const std::array payload {std::byte {0x2a}};
auto pending = a.send(b_identity.id, payload, now + std::chrono::milliseconds {500});
if (!pending || !drive(40, 40)) return 1;
if (pending->wait_for(std::chrono::milliseconds {0}) == std::future_status::ready) {
    const auto result = pending->get(); // Check result.status and diagnostic observations.
}
const auto messages = b.take_received_messages();
```

Real applications must provide a transport satisfying `fyg::transport_policy`
and an admission policy satisfying `fyg::admission_policy`; several transports
can be passed to the same node. Supply a unique nonzero ID, and when reusing an
ID, persist and increase its nonzero incarnation across restarts. Poll using a
monotonic clock, process errors and received messages, and keep polling while
send or service futures are pending. A validator or allowlist must also verify
the peer's claimed identity: FyG's handshake does not authenticate it.

### Same-host processes on Linux

`fyg::local_transport` automatically discovers other FyG processes running as
the same Linux user through a private AF_UNIX socket directory. Both processes
must be able to access the same directory; by default it uses
`$XDG_RUNTIME_DIR/fyg`, or `/tmp/fyg-<uid>` when no runtime directory is set.
It creates the final directory when needed; an existing directory must be
owned by the current user and have no group or other permissions. The transport
checks the connecting process's OS user and bounds peers, events, frame sizes,
and send queues. This is OS-user isolation, not authentication of FyG node IDs;
applications still need a suitable admission policy. On non-Linux platforms
the API is present, but `start()` returns `transport_error::unavailable`.

Build `fyg_local_example`, then run one server and one client as the same user
in separate terminals. The example uses a permissive admission policy and
fixed IDs for demonstration only:

```sh
cmake --build build/debug --target fyg_local_example
build/debug/src/fyg_local_example server
build/debug/src/fyg_local_example client
```

The server advertises a capability and an `echo` service; the client waits for
the advertised capability, invokes the service, and exits after receiving the
response. Stop the server with Ctrl+C. `tests/local_transport_test.cpp` also
exercises automatic discovery, ordered frame exchange, queue backpressure,
stale socket cleanup, disconnect/reconnect, and a real two-process node
exchange.

Use `register_service()` and `invoke()` for request/response capabilities;
see [`tests/network_core_test.cpp`](tests/network_core_test.cpp) for complete
multi-hop and service examples. See [ARCHITECTURE.md](ARCHITECTURE.md) for
the implementation map, lifecycle, constraints, and pending platform adapters,
including a [discovery and request sequence diagram](ARCHITECTURE.md#discovery-and-request-protocol).

### BLE framing

`fyg::fragment_ble_frame` and `fyg::ble_reassembler` provide the shared BLE
framing layer. Version 1 uses the service UUID in `fyg::ble_service_uuid`, a
client-to-server write-with-response characteristic, and a server-to-client
indication characteristic. There is not yet a desktop or ESP32 BLE adapter;
the framing layer alone does not discover, connect to, or communicate with a
device.

Future adapters can use `fyg::validate_ble_gatt_service` to check discovered
UUIDs and characteristic properties before a link is used. The return
characteristic must support indications but not notifications: some clients,
including BlueZ, can select notifications when both are offered, bypassing
indication confirmations. A successful check is not proof of radio support,
permissions, or connectivity; the adapter must also bound its discovery results
and handle those failures.

Each GATT value contains a 16-byte header followed by non-empty frame bytes.
The header contains two magic bytes (`FG`), a version byte (`1`), a reserved
zero byte, and three big-endian 32-bit integers: frame ID, total frame length,
and fragment offset. A sender uses a nonzero frame ID, sends fragments in
order, and avoids reusing an ID while that frame is in flight. A receiver must
maintain one `fyg::ble_reassembler` per connection and direction, call
`expire()` when idle, and reset it on disconnect. `max_value_size` is the GATT
characteristic value limit (typically the negotiated ATT MTU minus three), not
the ATT MTU; the default of 20 bytes works with the minimum 23-byte ATT MTU.
Frame size, fragment count, value size, and reassembly timeout are bounded.

For a future adapter, `fyg::ble_send_queue` maintains a bounded per-connection
FIFO and exposes one fragment at a time. Complete it only after the write
response or indication confirmation, using its completion ID. A failed or
uncertain fragment stops the queue; disconnect and reset both sides' framing
state before reuse. An adapter must also finish each frame within the receiver's
reassembly timeout. These utilities do not themselves implement GATT, radio
capability checks, connection lifecycle, or recovery.

A private callback mailbox is available to future platform implementations. It
bounds submitted records and fails closed on overflow, but it does not bound
operating-system callback queues or replace connection-generation checks.

## Nix and coverage

With Nix flakes enabled, `nix develop` provides the development tools and
`nix build` builds the library. `nix build .#fyg-test -L` builds and runs
the tests with GCC coverage instrumentation, producing
`result/coverage/cobertura.xml`. Alternatively, configure CMake with
`-DFYG_ENABLE_COVERAGE=ON` using GCC, run the tests, and use gcovr to
generate a report:

```sh
gcovr --root . --object-directory build --exclude 'tests/.*' --xml-pretty -o coverage.xml
```
