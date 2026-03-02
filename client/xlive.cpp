// xlive.cpp - xlive relay client implementation

#include "xlive.h"

#include <atomic>
#include <cstring>
#include <mutex>
#include <string>
#include <thread>

#ifdef _WIN32
#  define WIN32_LEAN_AND_MEAN
#  include <winsock2.h>
#  include <ws2tcpip.h>
#  pragma comment(lib, "ws2_32.lib")
   typedef SOCKET sock_t;
   static const sock_t BAD_SOCK = INVALID_SOCKET;
   static void sock_close(sock_t s) { closesocket(s); }
   static int  sock_error() { return WSAGetLastError(); }
   static void sock_init()  { WSADATA w; WSAStartup(MAKEWORD(2,2), &w); }
   static void sock_cleanup() { WSACleanup(); }
   static int  sock_recv(sock_t s, char* b, int n) { return recv(s, b, n, 0); }
   static int  sock_send(sock_t s, const char* b, int n) { return send(s, b, n, 0); }
#else
#  include <arpa/inet.h>
#  include <netdb.h>
#  include <netinet/in.h>
#  include <sys/socket.h>
#  include <unistd.h>
   typedef int sock_t;
   static const sock_t BAD_SOCK = -1;
   static void sock_close(sock_t s) { close(s); }
   static int  sock_error() { return errno; }
   static void sock_init()  {}
   static void sock_cleanup() {}
   static int  sock_recv(sock_t s, char* b, int n) { return recv(s, b, n, 0); }
   static int  sock_send(sock_t s, const char* b, int n) { return send(s, b, n, 0); }
#endif

// ---- protocol constants ----
static constexpr uint8_t MSG_HELLO      = 0x01;
static constexpr uint8_t MSG_REGISTER   = 0x03;
static constexpr uint8_t MSG_UNREGISTER = 0x04;
static constexpr uint8_t MSG_SEARCH     = 0x05;
static constexpr uint8_t MSG_HEARTBEAT  = 0x08;
static constexpr uint8_t MSG_HELLO_ACK  = 0x81;
static constexpr uint8_t MSG_SESS_LIST  = 0x85;
static constexpr uint8_t MSG_ERROR      = 0x8F;

// ---- helpers ----

static uint16_t hton16(uint16_t v) {
    return (uint16_t)((v >> 8) | (v << 8));
}
static uint32_t hton32(uint32_t v) {
    return ((v & 0xFF000000) >> 24) | ((v & 0x00FF0000) >> 8)
         | ((v & 0x0000FF00) << 8)  | ((v & 0x000000FF) << 24);
}
static uint16_t ntoh16(uint16_t v) { return hton16(v); }
static uint32_t ntoh32(uint32_t v) { return hton32(v); }

static bool send_all(sock_t s, const uint8_t* buf, int len) {
    int sent = 0;
    while (sent < len) {
        int n = sock_send(s, (const char*)(buf + sent), len - sent);
        if (n <= 0) return false;
        sent += n;
    }
    return true;
}

static bool recv_all(sock_t s, uint8_t* buf, int len) {
    int got = 0;
    while (got < len) {
        int n = sock_recv(s, (char*)(buf + got), len - got);
        if (n <= 0) return false;
        got += n;
    }
    return true;
}

static bool send_packet(sock_t s, uint8_t type, const uint8_t* payload, uint16_t len) {
    uint8_t hdr[3];
    hdr[0] = type;
    hdr[1] = (uint8_t)(len >> 8);
    hdr[2] = (uint8_t)(len & 0xFF);
    if (!send_all(s, hdr, 3)) return false;
    if (len > 0 && !send_all(s, payload, len)) return false;
    return true;
}

static bool recv_packet(sock_t s, uint8_t& type, uint8_t* buf, uint16_t buf_cap, uint16_t& out_len) {
    uint8_t hdr[3];
    if (!recv_all(s, hdr, 3)) return false;
    type = hdr[0];
    uint16_t len = ((uint16_t)hdr[1] << 8) | hdr[2];
    out_len = len;
    if (len == 0) return true;
    if (len > buf_cap) return false;
    return recv_all(s, buf, len);
}

// ---- state ----

struct XLiveState {
    std::mutex        mu;
    sock_t            sock = BAD_SOCK;
    std::atomic<bool> connected{false};
    std::thread       hb_thread;
    std::atomic<bool> hb_running{false};

    uint32_t title_id = 0;
    uint32_t client_id = 0;
    uint8_t  xnaddr[36] = {};
    char     player_name[33] = {};
};

static XLiveState g_state;

// ---- heartbeat thread ----

static void heartbeat_thread_func() {
    static constexpr uint8_t pkt[3] = { MSG_HEARTBEAT, 0, 0 };
    while (g_state.hb_running.load(std::memory_order_relaxed)) {
        std::this_thread::sleep_for(std::chrono::seconds(20));
        if (!g_state.hb_running.load()) break;
        std::lock_guard<std::mutex> lock(g_state.mu);
        if (g_state.sock != BAD_SOCK) {
            send_all(g_state.sock, pkt, 3);
        }
    }
}

// ---- public API ----

namespace xlive {

bool Connect(const char* host, uint16_t port,
             uint32_t title_id,
             const uint8_t* xnaddr,
             const char* player_name) {
    sock_init();

    struct addrinfo hints = {}, *res = nullptr;
    hints.ai_family   = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    char port_str[8];
    snprintf(port_str, sizeof(port_str), "%u", port);
    if (getaddrinfo(host, port_str, &hints, &res) != 0 || !res) {
        return false;
    }

    sock_t s = socket(res->ai_family, res->ai_socktype, res->ai_protocol);
    if (s == BAD_SOCK) {
        freeaddrinfo(res);
        return false;
    }

    if (connect(s, res->ai_addr, (int)res->ai_addrlen) != 0) {
        sock_close(s);
        freeaddrinfo(res);
        return false;
    }
    freeaddrinfo(res);

    // Send HELLO: title_id(4) + xnaddr(36) + name(null-term)
    std::string name(player_name ? player_name : "Player");
    if (name.size() > 32) name.resize(32);
    uint8_t payload[4 + 36 + 33] = {};
    uint32_t tid_be = hton32(title_id);
    memcpy(payload + 0,  &tid_be, 4);
    memcpy(payload + 4,  xnaddr,  36);
    memcpy(payload + 40, name.c_str(), name.size() + 1);
    uint16_t plen = (uint16_t)(4 + 36 + name.size() + 1);

    if (!send_packet(s, MSG_HELLO, payload, plen)) {
        sock_close(s);
        return false;
    }

    // Wait for HELLO_ACK
    uint8_t type;
    uint8_t buf[256];
    uint16_t blen;
    if (!recv_packet(s, type, buf, sizeof(buf), blen) ||
        type != MSG_HELLO_ACK || blen < 4) {
        sock_close(s);
        return false;
    }

    std::lock_guard<std::mutex> lock(g_state.mu);
    g_state.sock      = s;
    g_state.title_id  = title_id;
    g_state.client_id = ntoh32(*(uint32_t*)buf);
    memcpy(g_state.xnaddr, xnaddr, 36);
    strncpy(g_state.player_name, name.c_str(), 32);
    g_state.connected.store(true, std::memory_order_release);

    // Start heartbeat thread
    g_state.hb_running.store(true, std::memory_order_release);
    g_state.hb_thread = std::thread(heartbeat_thread_func);

    return true;
}

void Disconnect() {
    g_state.hb_running.store(false, std::memory_order_release);
    {
        std::lock_guard<std::mutex> lock(g_state.mu);
        if (g_state.sock != BAD_SOCK) {
            sock_close(g_state.sock);
            g_state.sock = BAD_SOCK;
        }
        g_state.connected.store(false, std::memory_order_release);
    }
    if (g_state.hb_thread.joinable()) {
        g_state.hb_thread.join();
    }
    sock_cleanup();
}

bool IsConnected() {
    return g_state.connected.load(std::memory_order_acquire);
}

bool RegisterSession(const uint8_t* xnkid,
                     const uint8_t* qos_data, uint16_t qos_len,
                     uint8_t max_players) {
    if (qos_len > MAX_QOS_DATA) qos_len = MAX_QOS_DATA;

    // payload: xnkid(8) + max_players(1) + qos_len(2) + qos_data(N)
    uint16_t plen = (uint16_t)(8 + 1 + 2 + qos_len);
    uint8_t  payload[8 + 1 + 2 + MAX_QOS_DATA];
    memcpy(payload, xnkid, 8);
    payload[8] = max_players;
    payload[9]  = (uint8_t)(qos_len >> 8);
    payload[10] = (uint8_t)(qos_len & 0xFF);
    if (qos_len > 0) memcpy(payload + 11, qos_data, qos_len);

    std::lock_guard<std::mutex> lock(g_state.mu);
    if (g_state.sock == BAD_SOCK) return false;
    return send_packet(g_state.sock, MSG_REGISTER, payload, plen);
}

void UnregisterSession() {
    std::lock_guard<std::mutex> lock(g_state.mu);
    if (g_state.sock == BAD_SOCK) return;
    send_packet(g_state.sock, MSG_UNREGISTER, nullptr, 0);
}

int SearchSessions(Session* results, int max_results) {
    // Send SEARCH: title_id(4)
    uint8_t payload[4];
    uint32_t tid_be = hton32(g_state.title_id);
    memcpy(payload, &tid_be, 4);

    uint8_t type;
    uint8_t buf[8192];
    uint16_t blen;

    {
        std::lock_guard<std::mutex> lock(g_state.mu);
        if (g_state.sock == BAD_SOCK) return -1;
        if (!send_packet(g_state.sock, MSG_SEARCH, payload, 4)) return -1;
        if (!recv_packet(g_state.sock, type, buf, sizeof(buf), blen)) return -1;
    }

    if (type != MSG_SESS_LIST || blen < 2) return -1;

    int count = (int)(((uint16_t)buf[0] << 8) | buf[1]);
    int idx = 2;
    int filled = 0;

    for (int i = 0; i < count && filled < max_results; i++) {
        if (idx + 8 + 36 + 1 + 1 + 2 > blen) break;
        Session& s = results[filled++];
        memcpy(s.xnkid,       buf + idx, 8);  idx += 8;
        memcpy(s.host_xnaddr, buf + idx, 36); idx += 36;
        s.current_players = buf[idx++];
        s.max_players     = buf[idx++];
        s.qos_len = ((uint16_t)buf[idx] << 8) | buf[idx+1]; idx += 2;
        if (s.qos_len > MAX_QOS_DATA) s.qos_len = MAX_QOS_DATA;
        if (idx + s.qos_len > blen) { s.qos_len = 0; break; }
        memcpy(s.qos_data, buf + idx, s.qos_len); idx += s.qos_len;
    }
    return filled;
}

void Heartbeat() {
    std::lock_guard<std::mutex> lock(g_state.mu);
    if (g_state.sock == BAD_SOCK) return;
    static constexpr uint8_t pkt[3] = { MSG_HEARTBEAT, 0, 0 };
    send_all(g_state.sock, pkt, 3);
}

}  // namespace xlive
