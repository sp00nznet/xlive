# xlive relay

A lightweight relay server that stands in for Xbox Live session management in
static-recompiled Xbox 360 titles. Game-agnostic — any title using the xlive
client library can discover sessions through this server.

![Dashboard](relay.png)

## What it does

Xbox 360 games use Xbox Live's XGI layer for multiplayer session creation and
discovery. This relay replaces that layer:

- Hosts register their session (XNKID + QoS metadata) with the relay
- Clients query the relay to find open sessions
- Actual game data flows peer-to-peer over XNet (same as the original LAN
  transport layer the game uses for System Link)

## Architecture

```
[Game A - host]          [Relay Server]          [Game B - client]
  XNetQosListen   ──── register session ────►
                                                search sessions ────► XNetQosLookup
  ◄──────────────────── session list  ──────────────────────────────
  ◄══════════════════ XNet P2P game traffic ═══════════════════════►
```

## Server

### Run with Docker (recommended)

```sh
docker compose up -d
```

Dashboard available at `http://localhost:36001/dashboard`

### Run from source

Requires Go 1.21+.

```sh
cd server
go build -o xlive-relay .
./xlive-relay -addr :36000 -http :36001
```

**Windows:**
```cmd
cd server
go build -o xlive-relay.exe .
xlive-relay.exe -addr :36000 -http :36001
```

### Flags

| Flag            | Default   | Description                        |
|-----------------|-----------|------------------------------------|
| `-addr`         | `:36000`  | TCP control port                   |
| `-http`         | `:36001`  | HTTP dashboard/API port            |
| `-max-sessions` | `1000`    | Maximum concurrent sessions        |
| `-v`            | off       | Verbose per-client logging         |

### Management API

| Endpoint                          | Method   | Description             |
|-----------------------------------|----------|-------------------------|
| `/dashboard`                      | GET      | Web dashboard           |
| `/api/sessions`                   | GET      | List active sessions    |
| `/api/sessions?xnkid=AABB...`     | DELETE   | Remove a session        |
| `/api/stats`                      | GET      | Server statistics       |

The dashboard resolves known title IDs to game names (e.g. `0x584109A8` →
*Vigilante 8 Arcade*). Unknown titles show the raw hex ID.

## Client Library (C++)

Add `client/` to your project. No external dependencies.

```cmake
add_subdirectory(path/to/xlive/client)
target_link_libraries(your_target PRIVATE xlive)
```

```cpp
#include <xlive.h>

// On startup, after your XNADDR is ready:
xlive::Connect("relay.example.com", 36000,
               0x584109A8,  // title ID
               my_xnaddr,   // 36-byte XNADDR
               "PlayerName");

// Register callbacks for server-pushed join/leave events (host side).
// These fire from the background reader thread.
xlive::SetCallbacks(
    [](const xlive::PeerInfo& peer) {
        // A player joined your session
        // peer.xnkid, peer.xnaddr, peer.peer_id
    },
    [](const uint8_t* xnkid, uint32_t peer_id) {
        // A player left your session
    });

// When hosting a session:
xlive::RegisterSession(xnkid, qos_data, qos_len, max_players);

// When searching for sessions:
xlive::Session sessions[32];
int count = xlive::SearchSessions(sessions, 32);

// When joining a session:
uint8_t host_xnaddr[36];
if (xlive::JoinSession(xnkid, host_xnaddr)) {
    // connect to host at host_xnaddr via XNet
}

// When leaving a session:
xlive::LeaveSession(xnkid);

// On shutdown:
xlive::Disconnect();
```

## Protocol

Binary, big-endian (matching Xbox 360 convention). TCP port 36000.

All packets: `u8 type | u16 length | [payload]`

### Client → Server

| Type | Name        | Payload                                              |
|------|-------------|------------------------------------------------------|
| 0x01 | HELLO       | title_id(4) xnaddr(36) name(≤32, null-term)          |
| 0x03 | REGISTER    | xnkid(8) max_players(1) qos_len(2) qos_data(N)       |
| 0x04 | UNREGISTER  | (empty)                                              |
| 0x05 | SEARCH      | title_id(4) — 0 = use connected title                |
| 0x06 | JOIN        | xnkid(8) — join a session; triggers push to host     |
| 0x07 | LEAVE       | xnkid(8) — leave a session; triggers push to host    |
| 0x08 | HEARTBEAT   | (empty) — sent every 20s to keep session alive       |

### Server → Client

| Type | Name          | Payload                                                          |
|------|---------------|------------------------------------------------------------------|
| 0x81 | HELLO_ACK     | client_id(4)                                                     |
| 0x85 | SESSION_LIST  | count(2) + [xnkid(8) xnaddr(36) cur(1) max(1) qos_len(2) qos(N)] × N |
| 0x86 | JOIN_ACK      | xnkid(8) host_xnaddr(36) — response to JOIN                     |
| 0x87 | PLAYER_JOINED | xnkid(8) peer_xnaddr(36) peer_id(4) — pushed to session host    |
| 0x88 | PLAYER_LEFT   | xnkid(8) peer_id(4) — pushed to session host                    |
| 0x8F | ERROR         | code(4) msg(≤64, null-term)                                      |

Sessions expire after 90 seconds without a heartbeat.

## Firewall / port forwarding

- TCP 36000 — control (session registry)
- TCP 36001 — HTTP dashboard (internal only, don't expose publicly)
- UDP varies — game-specific XNet ports (game opens these itself for P2P traffic)

For internet play, only TCP 36000 needs to be publicly accessible. Game traffic
is peer-to-peer; players need to forward whatever UDP port the game uses (or be
on the same LAN/VPN).
