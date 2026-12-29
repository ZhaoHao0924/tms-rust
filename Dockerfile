# 基础镜像默认使用 Docker 官方镜像，国内可用 --build-arg 指向镜像源
ARG BUILDER_IMAGE=debian:bookworm-slim

# ============= 构建阶段 =============
FROM ${BUILDER_IMAGE} AS builder

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates curl build-essential musl-tools \
    && rm -rf /var/lib/apt/lists/*

# Rust 工具链通过官方 rustup 安装，不依赖任何第三方镜像站
# 如需加速，可传 --build-arg RUSTUP_DIST_SERVER=https://mirrors.tuna.tsinghua.edu.cn/rustup
ARG RUSTUP_DIST_SERVER=https://static.rust-lang.org
ENV RUSTUP_HOME=/usr/local/rustup \
    CARGO_HOME=/usr/local/cargo \
    PATH=/usr/local/cargo/bin:$PATH

RUN curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs \
      | sh -s -- -y --profile minimal --default-toolchain stable --no-modify-path \
    && rustup target add x86_64-unknown-linux-musl

# musl 静态链接：ring 等含 C 代码的依赖走 musl-gcc
ENV CC_x86_64_unknown_linux_musl=musl-gcc \
    AR_x86_64_unknown_linux_musl=ar

WORKDIR /app

# 先拷贝依赖清单，利用层缓存
COPY Cargo.toml Cargo.lock ./
COPY src ./src

RUN cargo build --release --target x86_64-unknown-linux-musl \
    && strip target/x86_64-unknown-linux-musl/release/tms_rust

# 预建 /data 并交给 uid 1000，命名卷会继承该属主
RUN mkdir -p /data && touch /data/.keep && chown -R 1000:1000 /data

# ============= 运行阶段（无基础镜像，仅静态二进制）=============
FROM scratch

COPY --from=builder /app/target/x86_64-unknown-linux-musl/release/tms_rust /tms_rust
COPY --from=builder --chown=1000:1000 /data/.keep /data/.keep

# 端口、配置路径、初始设备号均可用环境变量覆盖
ENV PORT=5000 \
    CONFIG_PATH=/data/config.json \
    RUST_LOG=info

VOLUME ["/data"]
USER 1000:1000
EXPOSE 5000

CMD ["/tms_rust"]
