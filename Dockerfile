# ---- Build stage: compile HookForge with the full Rust toolchain ----
FROM rust:1-bookworm AS build
WORKDIR /app
COPY Cargo.toml Cargo.lock build.rs ./
COPY migrations ./migrations
COPY src ./src
RUN cargo build --release --locked

# ---- Run stage: a small image with only the program ----
FROM debian:bookworm-slim
# CA certificates let HookForge make HTTPS calls to receivers.
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
# Run as a normal user, not root.
RUN useradd --system --uid 10001 hookforge
COPY --from=build /app/target/release/hookforge /usr/local/bin/hookforge
USER hookforge
# Inside a container we must listen on all interfaces, not only 127.0.0.1.
ENV HOOKFORGE_ADDR=0.0.0.0:3000
EXPOSE 3000
CMD ["hookforge"]
