FROM rust:slim AS build

RUN apt-get update \
    && apt-get install -y --no-install-recommends protobuf-compiler \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY proto ./proto
COPY ingestion-server ./ingestion-server
RUN cd ingestion-server && cargo build --release

FROM debian:trixie-slim
COPY --from=build /app/ingestion-server/target/release/ingestion-server /usr/local/bin/ingestion-server
EXPOSE 50051 9090
CMD ["ingestion-server"]
