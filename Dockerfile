FROM rust:1.91.0-bookworm AS builder

WORKDIR /build
COPY Cargo.toml Cargo.lock build.rs ./
COPY .cargo ./.cargo
COPY migrations ./migrations
COPY proto ./proto
COPY src ./src
COPY docs/reference/openapi.yaml ./docs/reference/openapi.yaml
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/build/target \
    cargo build --locked --release --bin durable-actors --bin durable-actors-host \
    && mkdir -p /out \
    && cp target/release/durable-actors target/release/durable-actors-host /out/

FROM oven/bun:1.4.2 AS sdk-builder
WORKDIR /build
COPY package.json bun.lock bunfig.toml ./
COPY sdk/package.json ./sdk/package.json
COPY sdk/bin ./sdk/bin
COPY packages/observer-ui/package.json ./packages/observer-ui/package.json
RUN bun install --frozen-lockfile --filter './sdk' --filter './packages/observer-ui'
COPY sdk/src ./sdk/src
COPY sdk/scripts/build-host-runtime.mjs ./sdk/scripts/build-host-runtime.mjs
COPY sdk/LICENSE.md ./sdk/LICENSE.md
RUN bun sdk/scripts/build-host-runtime.mjs /out/sdk

FROM sdk-builder AS sdk-warmup
COPY sdk/tsconfig.build.json ./sdk/tsconfig.build.json
COPY sdk/warmup ./sdk/warmup
# Only the public declarations matter here; the client generator's own types need the full SDK build.
RUN cd sdk && (bun run tsc -p tsconfig.build.json > /dev/null || test -f dist/index.d.ts) \
    && mkdir -p warmup/node_modules && ln -s /build/sdk warmup/node_modules/durable-actors \
    && bun src/compiler/deployment-build.ts warmup src/warmup.ts /out/warmup > /dev/null

FROM python:3.13-slim-bookworm AS python-sdk
WORKDIR /build
COPY sdk-python/pyproject.toml sdk-python/README.md sdk-python/LICENSE.md ./
COPY sdk-python/src ./src
RUN pip install --no-cache-dir .

FROM oven/bun:1.4.2 AS bun

FROM golang:1.26.0-bookworm AS collector-builder
WORKDIR /build
RUN go install go.opentelemetry.io/collector/cmd/builder@v0.163.0
COPY collector ./
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 builder --config builder-config.yaml

FROM debian:bookworm-slim AS runtime-base
RUN apt-get update -qq \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends ca-certificates libssl3 \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir /customer \
    && useradd --uid 10000 --create-home --home-dir /home/runtime runtime
COPY LICENSE.md /usr/share/licenses/durable-actors/
COPY third_party/terse-ltx/LICENSE /usr/share/licenses/terse-ltx/
COPY third_party/terse-litestream/LICENSE third_party/terse-litestream/NOTICE /usr/share/licenses/terse-litestream/
USER 10000:10000
ENV RUST_LOG=warn,durable_actors=info
ENTRYPOINT ["/usr/local/bin/durable-actors"]

FROM runtime-base AS typescript
COPY --from=builder /out/durable-actors-host /usr/local/bin/durable-actors
COPY --from=bun /usr/local/bin/bun /usr/local/bin/bun
COPY --from=sdk-builder /out/sdk /node_modules/durable-actors
ENV DURABLE_ACTORS_SDK_HOST=/node_modules/durable-actors/host.js
ENV DURABLE_ACTORS_EXECUTOR_RUNTIME=typescript

FROM python:3.13-slim-bookworm AS python
RUN apt-get update -qq \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends ca-certificates libssl3 \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir /customer \
    && useradd --uid 10000 --create-home --home-dir /home/runtime runtime
COPY --from=python-sdk /usr/local /usr/local
COPY --from=builder /out/durable-actors-host /usr/local/bin/durable-actors
COPY --from=runtime-base /usr/share/licenses /usr/share/licenses
USER 10000:10000
ENV RUST_LOG=warn,durable_actors=info
ENV DURABLE_ACTORS_EXECUTOR_RUNTIME=python
ENTRYPOINT ["/usr/local/bin/durable-actors"]

FROM debian:bookworm-slim AS collector
RUN apt-get update -qq \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=collector-builder /build/build/otelcol-durable-actors /usr/local/bin/otelcol
USER 10001:10001
ENTRYPOINT ["/usr/local/bin/otelcol"]

FROM runtime-base AS control-plane
COPY --from=builder /out/durable-actors /usr/local/bin/durable-actors
ENV DURABLE_ACTORS_PROCESS_ROLE=control_plane

FROM typescript AS firecracker-guest
USER root
RUN mkdir /slot
COPY --from=sdk-warmup /out/warmup /node_modules/durable-actors/warmup

# Amazon Linux's microVM kernel built with Firecracker's validated guest config, plus EROFS for a
# read-only root.
FROM debian:bookworm-slim AS guest-kernel
RUN apt-get update -qq \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends build-essential bc bison flex \
        libelf-dev libssl-dev curl ca-certificates python3 cpio kmod \
    && rm -rf /var/lib/apt/lists/*
ARG GUEST_KERNEL=microvm-kernel-6.18.25-57.115.amzn2023
ARG GUEST_KERNEL_CONFIG=5d68cf7f79936b3888a530a942fd2d7b54cf6e07
RUN curl -fsSL --retry 5 --retry-all-errors --retry-delay 2 -o /tmp/linux.tgz \
        https://github.com/amazonlinux/linux/archive/refs/tags/$GUEST_KERNEL.tar.gz \
    && mkdir /linux && tar -xzf /tmp/linux.tgz -C /linux --strip-components=1 && rm /tmp/linux.tgz \
    && curl -fsSL --retry 5 --retry-all-errors --retry-delay 2 -o /linux/.config \
        https://raw.githubusercontent.com/firecracker-microvm/firecracker/$GUEST_KERNEL_CONFIG/resources/guest_configs/microvm-kernel-ci-x86_64-6.18.config \
    && cd /linux && scripts/config --enable EROFS_FS --disable CRYPTO_FIPS140_EXTMOD && make olddefconfig >/dev/null \
    && make -j"$(nproc)" vmlinux >/dev/null && cp vmlinux /vmlinux-6.18 && rm -rf /linux

# Only what the guest runs: the host binary, Bun, the SDK and the libraries they link.
FROM firecracker-guest AS firecracker-guest-min
RUN set -e; mkdir -p /min; \
    for binary in /usr/local/bin/durable-actors /usr/local/bin/bun; do \
        cp --parents "$binary" /min; \
        ldd "$binary" | grep -oE '/[^ ]+' | while read -r lib; do cp --parents -L "$lib" /min; done; \
    done; \
    cp -a --parents /node_modules /etc/ssl/certs/ca-certificates.crt /etc/passwd /etc/group /etc/hosts /min; \
    mkdir -p /min/proc /min/sys /min/dev /min/tmp /min/run /min/customer /min/slot; \
    ln -s /tmp/resolv.conf /min/etc/resolv.conf

FROM debian:bookworm-slim AS firecracker-images
RUN apt-get update -qq \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends ca-certificates curl e2fsprogs erofs-utils \
    && rm -rf /var/lib/apt/lists/*
COPY --from=guest-kernel /vmlinux-6.18 /vmlinux-6.18
COPY --from=firecracker-guest-min /min /rootfs-min/
RUN mkfs.erofs /rootfs.erofs /rootfs-min && rm -rf /rootfs-min
RUN curl -fsSL --retry 5 --retry-all-errors --retry-delay 2 -o /tmp/firecracker.tgz \
        https://github.com/firecracker-microvm/firecracker/releases/download/v1.18.0/firecracker-v1.18.0-x86_64.tgz \
    && curl -fsSL --retry 5 --retry-all-errors --retry-delay 2 -o /vmlinux \
        https://s3.amazonaws.com/spec.ccfc.min/firecracker-ci/v1.15/x86_64/vmlinux-6.1.155 \
    && echo "1ac8eec866dd5eea14efecf6323e22b23eea24054545338a5b34bc5bca6623cd  /tmp/firecracker.tgz" | sha256sum -c - \
    && echo "e20e46d0c36c55c0d1014eb20576171b3f3d922260d9f792017aeff53af3d4f2  /vmlinux" | sha256sum -c - \
    && tar -xzOf /tmp/firecracker.tgz release-v1.18.0-x86_64/firecracker-v1.18.0-x86_64 > /firecracker \
    && tar -xzOf /tmp/firecracker.tgz release-v1.18.0-x86_64/jailer-v1.18.0-x86_64 > /jailer \
    && chmod 755 /firecracker /jailer
COPY --from=firecracker-guest / /rootfs/
RUN rm -f /rootfs/etc/resolv.conf && ln -s /tmp/resolv.conf /rootfs/etc/resolv.conf \
    && mke2fs -q -t ext4 -L rootfs -d /rootfs /rootfs.ext4 "$(( $(du -sm /rootfs | cut -f1) * 3 / 2 + 64 ))M" \
    && truncate -s 10G /slot.ext4 \
    && mke2fs -q -t ext4 -F -L slot -E root_owner=10000:10000,lazy_itable_init=1,lazy_journal_init=1 /slot.ext4

FROM debian:bookworm-slim AS firecracker-agent
RUN apt-get update -qq \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends ca-certificates iproute2 iptables procps \
    && rm -rf /var/lib/apt/lists/*
COPY --from=firecracker-images /firecracker /jailer /vmlinux /rootfs.ext4 /slot.ext4 /vmlinux-6.18 /rootfs.erofs /work/
COPY --from=builder /out/durable-actors /usr/local/bin/durable-actors
COPY --chmod=755 firecracker/netns.sh /work/netns.sh
ENV DURABLE_ACTORS_PROCESS_ROLE=firecracker_agent RUST_LOG=warn,durable_actors=info
ENTRYPOINT ["/usr/local/bin/durable-actors"]
