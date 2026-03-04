# Distributed Message Broker System (C++)

A high-performance, thread-safe distributed message broker implementing the **Publisher-Subscriber** pattern in modern C++17. This is a ground-up rewrite of the [original Python implementation](../Distributed-Message-Broker-System/), fixing all identified bugs and adding production-quality features.

## Architecture

```
┌──────────────┐     TCP (length-prefixed)     ┌──────────────────┐
│  Publisher    │ ──────────────────────────▶   │                  │
│  CLI Client   │                               │  Message Broker  │
└──────────────┘                               │    (Server)      │
                                               │                  │
┌──────────────┐     TCP (length-prefixed)     │  • Topic Store   │
│  Subscriber  │ ◀──────────────────────────── │  • Per-subscriber │
│  CLI Client   │                               │    offsets       │
└──────────────┘                               │  • Thread-safe   │
                                               └──────────────────┘
```

### Key Design Decisions

| Problem in Original | Solution in C++ |
|---------------------|----------------|
| TCP fragmentation corrupts `#`-delimited messages | **Length-prefixed framing** (4-byte header + payload) |
| `pull()` destroys messages for all subscribers | **Per-subscriber read offsets** — each subscriber tracks its own position |
| No thread safety (concurrent coroutine mutation) | **`std::shared_mutex`** for concurrent reads, exclusive writes |
| Subscriber busy-polls at 100% CPU | **Configurable poll interval** (default 1 second) |
| No graceful shutdown | **SIGINT/SIGTERM** signal handlers |
| `asyncio.wait(0.1)` bug in tests | Uses `std::this_thread::sleep_for` correctly |
| No unsubscribe support | Full `subscribe` / `unsubscribe` commands |
| No topic listing | `listTopics` command with message & subscriber counts |

## Prerequisites

- **CMake** ≥ 3.14
- **C++17** compatible compiler (Clang, GCC, or Apple Clang)
- **macOS** or **Linux** (uses POSIX sockets)

## Building

```bash
cd Distributed-Message-Broker-System-CPP
mkdir -p build && cd build
cmake ..
make -j$(sysctl -n hw.ncpu)   # macOS
# make -j$(nproc)              # Linux
```

This produces the following executables in `build/`:

| Executable | Path |
|-----------|------|
| Broker Server | `server/broker_server` |
| Publisher CLI | `client/publisher` |
| Subscriber CLI | `client/subscriber` |
| Benchmarks | `benchmark/benchmark_*` |
| Ping-Pong Test | `test/ping_pong_test` |

## Usage

### 1. Start the Message Broker

```bash
./build/server/broker_server
# Or with custom host/port:
./build/server/broker_server --host 0.0.0.0 --port 8888
```

### 2. Publisher Commands

```bash
# Create a topic
./build/client/publisher --create my_topic

# Publish a message
./build/client/publisher --publish my_topic "Hello, world!"

# List all topics
./build/client/publisher --list

# Delete a topic
./build/client/publisher --delete my_topic
```

### 3. Subscriber Commands

```bash
# Subscribe to a topic
./build/client/subscriber --subscribe my_topic

# Subscribe and continuously listen for new messages
./build/client/subscriber --subscribe my_topic --listen my_topic

# Custom poll interval (500ms)
./build/client/subscriber --subscribe my_topic --listen my_topic --interval 500

# One-shot pull
./build/client/subscriber --pull my_topic

# Unsubscribe
./build/client/subscriber --unsubscribe my_topic
```

## Benchmarking

Start the broker server first, then run any benchmark:

```bash
# Create-topic throughput
./build/benchmark/benchmark_create_topic --clients 4 --duration 10

# Send-message throughput
./build/benchmark/benchmark_send --clients 4 --duration 10

# Subscribe throughput
./build/benchmark/benchmark_subscribe --clients 4 --duration 10

# Pull throughput
./build/benchmark/benchmark_pull --clients 3 --duration 10

# End-to-end ping-pong test
./build/test/ping_pong_test --pairs 3 --messages 50
```

## Project Structure

```
Distributed-Message-Broker-System-CPP/
├── CMakeLists.txt                # Top-level build
├── README.md                     # This file
├── common/
│   ├── protocol.h                # Length-prefixed message framing
│   └── thread_safe_map.h         # Thread-safe map wrapper
├── server/
│   ├── CMakeLists.txt
│   ├── message_broker.h/cpp      # Core broker logic
│   ├── client_session.h/cpp      # Per-client TCP session
│   └── main.cpp                  # Server entry point
├── client/
│   ├── CMakeLists.txt
│   ├── broker_client.h/cpp       # Shared TCP client
│   ├── publisher_main.cpp        # Publisher CLI
│   └── subscriber_main.cpp       # Subscriber CLI
├── benchmark/
│   ├── CMakeLists.txt
│   ├── benchmark_create_topic.cpp
│   ├── benchmark_send.cpp
│   ├── benchmark_subscribe.cpp
│   └── benchmark_pull.cpp
└── test/
    ├── CMakeLists.txt
    └── ping_pong_test.cpp        # Publisher↔Subscriber test
```

## Wire Protocol

All messages use **length-prefixed framing**:

```
┌─────────────────┬────────────────────────┐
│ 4 bytes (BE)    │ N bytes (UTF-8)        │
│ payload length  │ command#topic[#message] │
└─────────────────┴────────────────────────┘
```

### Commands

| Command | Format | Description |
|---------|--------|-------------|
| `createTopic` | `createTopic#<topic>` | Create a new topic |
| `deleteTopic` | `deleteTopic#<topic>` | Delete a topic and all its data |
| `send` | `send#<topic>#<message>` | Publish a message to a topic |
| `subscribe` | `subscribe#<topic>` | Subscribe to a topic |
| `unsubscribe` | `unsubscribe#<topic>` | Unsubscribe from a topic |
| `pull` | `pull#<topic>` | Pull unseen messages from a topic |
| `listTopics` | `listTopics#` | List all topics with stats |

## License

This project is licensed under the [MIT License](LICENSE).

## Contact

For questions or inquiries, contact [shaswatshah2727@gmail.com](mailto:shaswatshah2727@gmail.com).
