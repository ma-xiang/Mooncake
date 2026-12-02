#!/usr/bin/env bash
# Mooncake cvm_controller_ha_test 容器化一键验证
# 用法：./run_ut.sh <mooncake 源码目录>
# 前置：源码目录已在 f503bf0 上应用过 cvm_controller_ha_test.patch
set -e
SRC="${1:?用法: ./run_ut.sh /path/to/mooncake}"
SRC="$(cd "$SRC" && pwd)"
cd "$(dirname "$0")"
echo "== 1/2 构建环境镜像（首次约 5-10 分钟）"
docker build -t mooncake-ut-env .
echo "== 2/2 编译 + 运行 7 个 HA 用例（首次编译约 30 分钟）"
JOBS="${JOBS:-4}"   # 并行度：默认 4，内存 16GB+ 可 JOBS=8 ./run_ut.sh ...
exec docker run --rm -v "$SRC:/src" mooncake-ut-env bash -c '
  set -e
  git submodule update --init extern/pybind11
  cmake -S . -B build-store -DBUILD_UNIT_TESTS=ON -DWITH_STORE_RUST=OFF \
        -DWITH_TE=OFF -DCMAKE_BUILD_TYPE=Release
  cmake --build build-store --target cvm_controller_ha_test -j"'"$JOBS"'"
  echo "==== 运行 UT（etcd 自动启动）===="
  etcd --listen-client-urls http://127.0.0.1:12379 \
       --advertise-client-urls http://127.0.0.1:12379 \
       --listen-peer-urls http://127.0.0.1:12380 \
       --data-dir /tmp/etcd-data >/tmp/etcd.log 2>&1 &
  ETCD_PID=$!
  sleep 2
  TEST_RC=0
  ./build-store/mooncake-store/tests/cvm_controller_ha_test || TEST_RC=$?
  kill $ETCD_PID 2>/dev/null || true
  exit $TEST_RC'
