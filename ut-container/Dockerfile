FROM ubuntu:24.04
ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends \
    cmake g++ git ca-certificates curl \
    libyaml-cpp-dev libboost-dev libboost-context-dev \
    libboost-filesystem-dev libgflags-dev libgtest-dev \
    libxxhash-dev libjsoncpp-dev libibverbs-dev libglog-dev \
 && rm -rf /var/lib/apt/lists/*
# etcd 官方二进制（测试的协调后端，容器内随用随启）
RUN curl -L https://github.com/etcd-io/etcd/releases/download/v3.5.17/etcd-v3.5.17-linux-amd64.tar.gz \
    | tar xz -C /usr/local/bin --strip-components=1 etcd-v3.5.17-linux-amd64/etcd \
 && etcd --version
WORKDIR /src
