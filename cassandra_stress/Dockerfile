# Stage 1: Build lightweight Go HTTP stress runner
FROM golang:1.22-alpine AS builder

WORKDIR /src
COPY go.mod ./
COPY cmd ./cmd
COPY internal ./internal

RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/stress-runner ./cmd/runner

# Stage 2: Runtime image with cassandra-stress (Java + Cassandra tools)
# Note: We override ENTRYPOINT so Cassandra daemon does NOT start; only our runner API runs.
FROM cassandra:4.1

ENV PATH="/opt/cassandra/tools/bin:/opt/cassandra/bin:${PATH}"
ENV STRESS_BIN="/opt/cassandra/tools/bin/cassandra-stress"
ENV PROFILES_DIR="/profiles"
ENV PORT="8081"

COPY --from=builder /out/stress-runner /usr/local/bin/stress-runner
COPY profiles /profiles

EXPOSE 8081

ENTRYPOINT ["/usr/local/bin/stress-runner"]
