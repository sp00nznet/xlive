// xlive.h - xlive relay client library
// Connects to an xlive relay server to register/discover sessions.
// Game-agnostic: pass your title ID and XNADDR and it handles the rest.
//
// Thread safety: all public functions are thread-safe.
// Callbacks fire from the background reader thread; do not call back into
// the xlive API from within a callback.

#pragma once

#include <cstdint>
#include <functional>
#include <string>
#include <vector>

namespace xlive {

// Maximum QoS data blob size.
static constexpr uint16_t MAX_QOS_DATA = 512;

// A discovered session entry.
struct Session {
    uint8_t  xnkid[8];         // Session ID
    uint8_t  host_xnaddr[36];  // Host's XNADDR
    uint8_t  current_players;
    uint8_t  max_players;
    uint8_t  qos_data[MAX_QOS_DATA];
    uint16_t qos_len;
};

// Peer info delivered via server-push notifications to the session host.
struct PeerInfo {
    uint8_t  xnkid[8];    // Session the peer joined/left
    uint8_t  xnaddr[36];  // Peer's XNADDR (join events only)
    uint32_t peer_id;     // Server-assigned client ID
};

// Callbacks invoked from the background reader thread when the server pushes
// join/leave notifications to the host. Pass empty std::function to disable.
// Note: do NOT call xlive API functions from inside a callback.
using PlayerJoinedCallback = std::function<void(const PeerInfo&)>;
using PlayerLeftCallback   = std::function<void(const uint8_t* xnkid, uint32_t peer_id)>;

// Register callbacks for server-push join/leave events.
// Safe to call before or after Connect().
void SetCallbacks(PlayerJoinedCallback on_joined, PlayerLeftCallback on_left);

// Initialize and connect to the relay server.
// title_id    : game's Xbox 360 title ID (e.g. 0x584109A8 for V8 Arcade)
// xnaddr      : 36-byte XNADDR to advertise to peers
// player_name : display name (up to 32 chars)
// Returns true on success. Returns false if already connected.
bool Connect(const char* host, uint16_t port,
             uint32_t title_id,
             const uint8_t* xnaddr,
             const char* player_name);

// Disconnect and clean up. Safe to call multiple times.
void Disconnect();

// Returns true if currently connected to the relay.
bool IsConnected();

// Register this client as a session host.
// xnkid       : 8-byte session identifier
// qos_data    : QoS blob advertised to searching clients
// qos_len     : length of qos_data (capped at MAX_QOS_DATA)
// max_players : maximum players for this session
bool RegisterSession(const uint8_t* xnkid,
                     const uint8_t* qos_data, uint16_t qos_len,
                     uint8_t max_players);

// Remove the hosted session.
void UnregisterSession();

// Search for open sessions with the connected title ID.
// results     : output buffer
// max_results : capacity of results array
// Returns number of sessions found, or -1 on error/timeout.
int SearchSessions(Session* results, int max_results);

// Join a session identified by xnkid.
// On success, fills out_host_xnaddr (36 bytes) with the host's XNADDR.
// The server will push a PLAYER_JOINED notification to the host.
// Returns true on success.
bool JoinSession(const uint8_t* xnkid, uint8_t* out_host_xnaddr);

// Leave a session. The server will push a PLAYER_LEFT notification to the host.
void LeaveSession(const uint8_t* xnkid);

// Send a manual heartbeat. Normally handled automatically every 20 seconds.
void Heartbeat();

}  // namespace xlive
