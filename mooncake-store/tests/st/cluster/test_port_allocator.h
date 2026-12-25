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

#pragma once

#include <mutex>
#include <string>
#include <vector>

namespace mooncake {
namespace st {

// Reserves ports outside the kernel's ephemeral range. An abstract Unix
// socket per port coordinates concurrent ST binaries in the same network
// namespace until the cluster shuts down.
class TestPortAllocator {
   public:
    static TestPortAllocator &Instance();

    // Returns a free port, or -1 when no port could be probed.
    int Reserve(const std::string &role);
    void ReleaseAll();

   private:
    TestPortAllocator() = default;

    std::mutex mutex_;
    std::vector<int> reservations_;
    int next_port_offset_ = -1;
};

}  // namespace st
}  // namespace mooncake
