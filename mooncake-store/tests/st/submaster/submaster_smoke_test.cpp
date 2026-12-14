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

#include "st_common.h"

namespace mooncake::st {
namespace {

class SubmasterSmokeTest : public ClusterTest {
   protected:
    void SetClusterSetupOptions(SubmasterClusterOptions& options) override {
        options.numMasters = 1;
    }
};

TEST_F(SubmasterSmokeTest, StartsAndServes) {
    ASSERT_TRUE(cluster().EtcdAlive());
    ASSERT_TRUE(cluster().IsMasterAlive(0)) << cluster().MasterLog(0);
    ASSERT_TRUE(cluster().WaitMasterRegistered(0, 10)) << cluster().MasterLog(0);
    EXPECT_TRUE(cluster().WaitMasterServing(0, 10)) << cluster().MasterLog(0);
}

}  // namespace
}  // namespace mooncake::st
