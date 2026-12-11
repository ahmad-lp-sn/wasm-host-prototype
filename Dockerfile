FROM node:22-bookworm-slim AS frontend

WORKDIR /dashboard
COPY dashboard/package.json dashboard/package-lock.json ./
RUN npm ci
COPY dashboard/ ./
RUN npm run build

FROM rust:1-bookworm AS build

WORKDIR /src
RUN rustup target add wasm32-unknown-unknown
COPY . .
RUN cargo build --release -p host --bin dashboard \
    && cargo build --release --target wasm32-unknown-unknown \
       -p guest_ping -p guest_pong -p guest_hang -p guest_signal

FROM debian:bookworm-slim

WORKDIR /app
RUN mkdir -p /app/wasm /data \
    && chown -R 10001:10001 /data
COPY --from=build /src/target/release/dashboard /usr/local/bin/dashboard
COPY --from=frontend /dashboard/dist /app/dashboard
COPY --from=build /src/target/wasm32-unknown-unknown/release/guest_ping.wasm /app/wasm/guest_ping.wasm
COPY --from=build /src/target/wasm32-unknown-unknown/release/guest_pong.wasm /app/wasm/guest_pong.wasm
COPY --from=build /src/target/wasm32-unknown-unknown/release/guest_hang.wasm /app/wasm/guest_hang.wasm
COPY --from=build /src/target/wasm32-unknown-unknown/release/guest_signal.wasm /app/wasm/guest_signal.wasm

ENV DASHBOARD_BIND=0.0.0.0:8080 \
    DASHBOARD_ASSET_DIR=/app/dashboard \
    DATA_DIR=/data \
    WASM_DIR=/app/wasm
EXPOSE 8080
USER 10001:10001
ENTRYPOINT ["/usr/local/bin/dashboard"]
