/**
 * Copyright (c) 2026 Alibaba Cloud Computing
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "cluster/test_port_allocator.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

#include <cstddef>
#include <fstream>

namespace mooncake {
namespace st {

TestPortAllocator &TestPortAllocator::Instance() {
    static TestPortAllocator instance;
    return instance;
}

int TestPortAllocator::Reserve(const std::string &) {
    std::lock_guard<std::mutex> guard(mutex_);
    int ephemeral_start = 32768;
    int ephemeral_end = 60999;
    std::ifstream range("/proc/sys/net/ipv4/ip_local_port_range");
    int start = 0;
    int end = 0;
    if (range >> start >> end) {
        ephemeral_start = start;
        ephemeral_end = end;
    }

    constexpr int kMinPort = 10000;
    constexpr int kPortCount = 65536 - kMinPort;
    if (next_port_offset_ < 0) {
        next_port_offset_ = getpid() % kPortCount;
    }
    for (int attempt = 0; attempt < kPortCount; ++attempt) {
        const int offset = (next_port_offset_ + attempt) % kPortCount;
        const int port = kMinPort + offset;
        if (port >= ephemeral_start && port <= ephemeral_end) {
            continue;
        }

        const int reservation = socket(AF_UNIX, SOCK_DGRAM | SOCK_CLOEXEC, 0);
        if (reservation < 0) {
            return -1;
        }
        sockaddr_un lease{};
        lease.sun_family = AF_UNIX;
        const std::string name = "mooncake-st-port-" + std::to_string(port);
        name.copy(lease.sun_path + 1, sizeof(lease.sun_path) - 1);
        const auto lease_len =
            offsetof(sockaddr_un, sun_path) + 1 + name.size();
        if (bind(reservation, reinterpret_cast<sockaddr *>(&lease), lease_len) !=
            0) {
            close(reservation);
            continue;
        }

        const int probe = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
        if (probe < 0) {
            close(reservation);
            return -1;
        }
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_ANY);
        addr.sin_port = htons(port);
        const bool available =
            bind(probe, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) == 0;
        close(probe);
        if (available) {
            reservations_.push_back(reservation);
            next_port_offset_ = (offset + 1) % kPortCount;
            return port;
        }
        close(reservation);
    }
    return -1;
}

void TestPortAllocator::ReleaseAll() {
    std::lock_guard<std::mutex> guard(mutex_);
    for (const int fd : reservations_) {
        close(fd);
    }
    reservations_.clear();
}

}  // namespace st
}  // namespace mooncake
