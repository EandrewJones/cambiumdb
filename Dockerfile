# syntax=docker/dockerfile:1
FROM rust:1.94-bookworm AS builder
WORKDIR /app
RUN apt-get update && apt-get install -y protobuf-compiler && rm -rf /var/lib/apt/lists/*
# Optional cargo features, e.g. --build-arg FEATURES="sentry aws-ssm"
ARG FEATURES=""
COPY Cargo.toml Cargo.lock build.rs ./
COPY proto/ proto/
COPY src/ src/
COPY crates/ crates/
RUN cargo build --release --features "${FEATURES}"

FROM ghcr.io/grpc-ecosystem/grpc-health-probe:v0.4.35 AS grpc-health-probe

FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=builder /app/target/release/cambiumdb /usr/local/bin/
COPY --from=grpc-health-probe /ko-app/grpc-health-probe /usr/local/bin/
EXPOSE 8080 50051
USER nonroot
ENTRYPOINT ["cambiumdb"]
