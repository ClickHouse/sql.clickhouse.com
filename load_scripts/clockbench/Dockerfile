FROM golang:1.26.1-bookworm AS loadgen-builder

WORKDIR /src/loadgen

COPY .clockbench-build/loadgen/go.mod ./
COPY .clockbench-build/loadgen/go.sum ./
RUN go mod download

COPY .clockbench-build/loadgen/ ./
RUN CGO_ENABLED=0 go build -trimpath -o /out/loadgen .

FROM debian:bookworm-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates \
        curl \
        python3 \
        python3-protobuf \
        python3-requests \
        python3-snappy \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /opt/clockbench

COPY .clockbench-build/generate.py ./
COPY .clockbench-build/REVISION ./
COPY .clockbench-build/lib ./lib
COPY .clockbench-build/sizes ./sizes
COPY --from=loadgen-builder /out/loadgen /usr/local/bin/clockbench-loadgen
COPY ingest.sh /usr/local/bin/clockbench-ingest
RUN chmod +x /usr/local/bin/clockbench-ingest

ENTRYPOINT ["/usr/local/bin/clockbench-ingest"]
