FROM debian:bookworm-slim AS build

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    autoconf \
    automake \
    libtool \
    cmake \
    libbsd-dev \
    curl \
    ca-certificates \
    pkg-config \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /work

# Build Redis 6.0.1 (matches RedisRaft Mar 2020 Module API requirements)
RUN curl -fsSL https://github.com/redis/redis/archive/refs/tags/6.0.1.tar.gz \
    | tar -xzf - \
    && mv redis-6.0.1 redis \
    && sed -i '/^#define HAVE_PROC_MAPS/ d' redis/src/config.h \
    && make -C redis -j"$(nproc)" MALLOC=libc CFLAGS="-O2 -fcommon"

# Copy RedisRaft source from repo root
COPY . /work/redisraft

# Fetch exact pinned dependency commits from d589127 (yossigo/raft moved to RedisLabs/raft)
RUN rm -rf /work/redisraft/deps/raft /work/redisraft/deps/hiredis /work/redisraft/deps/libuv \
    && mkdir -p /work/redisraft/deps/raft /work/redisraft/deps/hiredis /work/redisraft/deps/libuv \
    && curl -fsSL https://github.com/RedisLabs/raft/archive/b840945a59bc32e715018acaab36a4c19cbe14e5.tar.gz \
        | tar -xzf - --strip-components=1 -C /work/redisraft/deps/raft \
    && curl -fsSL https://github.com/redis/hiredis/archive/9ce15c4b39253792899cbbe338cee430811d0eb2.tar.gz \
        | tar -xzf - --strip-components=1 -C /work/redisraft/deps/hiredis \
    && curl -fsSL https://github.com/libuv/libuv/archive/2d427ee0083d1baf995df4ebf79a3f8890e9a3e1.tar.gz \
        | tar -xzf - --strip-components=1 -C /work/redisraft/deps/libuv

# Build only runtime deps (skip cmocka unit-test dep) and redisraft.so
RUN cd /work/redisraft \
    && mkdir -p .build \
    && make -C deps PREFIX=/work/redisraft/.build libuv hiredis raft \
    && touch .build/.deps_installed \
    && make redisraft.so CFLAGS="-g -Wall -std=c99 -fcommon -I/work/redisraft/.build/include -fPIC"

FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    libbsd0 \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /data /usr/local/lib

COPY --from=build /work/redis/src/redis-server /usr/local/bin/redis-server
COPY --from=build /work/redis/src/redis-cli /usr/local/bin/redis-cli
COPY --from=build /work/redisraft/redisraft.so /usr/local/lib/redisraft.so

EXPOSE 6379/tcp
ENTRYPOINT ["/usr/local/bin/redis-server"]
