FROM rust:1-bookworm AS build
WORKDIR /src
COPY . .
RUN cargo build --release --locked

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/* && useradd --uid 10001 --create-home --home-dir /data relay
COPY --from=build /src/target/release/hookrelay /usr/local/bin/
USER relay
WORKDIR /data
EXPOSE 8080
CMD ["hookrelay", "hookrelay.toml"]
