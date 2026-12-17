# Stage 1: Build
FROM rust:1.91-bookworm AS builder
WORKDIR /app
COPY . .
RUN cargo build --release

# Stage 2: Minimal runtime
FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y ca-certificates && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=builder /app/target/release/iot_ota_orchestrator .
CMD ["./iot_ota_orchestrator"]
