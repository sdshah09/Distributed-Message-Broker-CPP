#pragma once
// =============================================================================
// protocol.h — Length-prefixed message framing for reliable TCP communication
//
// Every message is sent as:  [4-byte big-endian length][UTF-8 payload]
//
// This eliminates TCP coalescing/fragmentation issues that were present in the
// original Python implementation which naively split on '#' delimiters.
// =============================================================================

#include <arpa/inet.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cstdint>
#include <cstring>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>

namespace protocol {

// ---------------------------------------------------------------------------
// Low-level send / recv helpers
// ---------------------------------------------------------------------------

/// Send exactly `len` bytes; retries on partial writes.
inline bool send_all(int sockfd, const void* buf, size_t len) {
    const char* ptr = static_cast<const char*>(buf);
    while (len > 0) {
        ssize_t n = ::send(sockfd, ptr, len, 0);
        if (n <= 0) return false;          // error or peer closed
        ptr += n;
        len -= static_cast<size_t>(n);
    }
    return true;
}

/// Receive exactly `len` bytes; retries on partial reads.
inline bool recv_all(int sockfd, void* buf, size_t len) {
    char* ptr = static_cast<char*>(buf);
    while (len > 0) {
        ssize_t n = ::recv(sockfd, ptr, len, 0);
        if (n <= 0) return false;          // error or peer closed
        ptr += n;
        len -= static_cast<size_t>(n);
    }
    return true;
}

// ---------------------------------------------------------------------------
// Framed message send / recv
// ---------------------------------------------------------------------------

/// Send a length-prefixed message.
inline bool send_message(int sockfd, const std::string& msg) {
    uint32_t net_len = htonl(static_cast<uint32_t>(msg.size()));
    if (!send_all(sockfd, &net_len, sizeof(net_len))) return false;
    if (!msg.empty() && !send_all(sockfd, msg.data(), msg.size())) return false;
    return true;
}

/// Receive a length-prefixed message.  Returns false on disconnect / error.
inline bool recv_message(int sockfd, std::string& out) {
    uint32_t net_len = 0;
    if (!recv_all(sockfd, &net_len, sizeof(net_len))) return false;
    uint32_t len = ntohl(net_len);
    if (len == 0) { out.clear(); return true; }
    out.resize(len);
    return recv_all(sockfd, &out[0], len);
}

// ---------------------------------------------------------------------------
// Command parsing helpers
// ---------------------------------------------------------------------------

/// Split a string by a delimiter character.
inline std::vector<std::string> split(const std::string& s, char delim) {
    std::vector<std::string> tokens;
    std::istringstream iss(s);
    std::string token;
    while (std::getline(iss, token, delim)) {
        tokens.push_back(token);
    }
    return tokens;
}

/// Build a '#'-delimited command string.
inline std::string make_command(const std::string& cmd,
                                const std::string& topic,
                                const std::string& payload = "") {
    if (payload.empty())
        return cmd + "#" + topic;
    return cmd + "#" + topic + "#" + payload;
}

}  // namespace protocol
