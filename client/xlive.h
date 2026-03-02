// xlive.h - xlive relay client library
// Connects to an xlive relay server to register/discover sessions.
// Game-agnostic: pass your title ID and XNADDR and it handles the rest.
//
// Thread safety: all public functions are thread-safe.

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

// Initialize and connect to the relay server.
// title_id  : game's Xbox 360 title ID (e.g. 0x584109A8 for V8 Arcade)
// xnaddr    : 36-byte XNADDR to advertise to peers (our local XNADDR)
// player_name: display name (up to 32 chars)
// Returns true on success.
bool Connect(const char* host, uint16_t port,
             uint32_t title_id,
             const uint8_t* xnaddr,
             const char* player_name);

// Disconnect and clean up.
void Disconnect();

// Returns true if currently connected to the relay.
bool IsConnected();

// Register this client as a session host.
// xnkid      : 8-byte session identifier
// qos_data   : QoS blob (advertised to searching clients)
// qos_len    : length of qos_data
// max_players: maximum players for this session
bool RegisterSession(const uint8_t* xnkid,
                     const uint8_t* qos_data, uint16_t qos_len,
                     uint8_t max_players);

// Remove the hosted session.
void UnregisterSession();

// Search for sessions with the connected title ID.
// results    : output buffer
// max_results: capacity of results array
// Returns number of sessions found, or -1 on error.
int SearchSessions(Session* results, int max_results);

// Send a heartbeat to keep the session alive.
// Called automatically by the background thread; you usually don't need this.
void Heartbeat();

}  // namespace xlive
