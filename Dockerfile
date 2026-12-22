# syntax=docker/dockerfile:1

FROM rust:1.100-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY benches ./benches
RUN cargo build -p sf-server --release --locked

FROM debian:bookworm-slim
RUN useradd --system --uid 10001 --home-dir /data --shell /usr/sbin/nologin sflogs \
    && mkdir -p /data \
    && chown sflogs:sflogs /data
COPY --from=build /src/target/release/sflogs /usr/local/bin/sflogs
USER sflogs
WORKDIR /data
EXPOSE 9428
VOLUME ["/data"]
ENTRYPOINT ["sflogs"]
CMD ["--listen", "0.0.0.0:9428", "--data-dir", "/data", "--wal", "group_commit", "--retention-days", "7"]
