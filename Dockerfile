# syntax=docker/dockerfile:1.7

FROM rust:1.95-slim-bookworm AS builder
WORKDIR /app

# Cache dependencies first
COPY Cargo.toml Cargo.lock* ./
RUN mkdir -p src && echo "fn main() {}" > src/main.rs \
    && cargo build --release \
    && rm -rf src

# Build the actual binary
COPY src ./src
RUN touch src/main.rs && cargo build --release

FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=builder /app/target/release/wow-ah-archiver /usr/local/bin/wow-ah-archiver

VOLUME ["/data"]
ENTRYPOINT ["/usr/local/bin/wow-ah-archiver"]
CMD ["--all", "--region", "us", "--out-dir", "/data", "--interval", "300"]

