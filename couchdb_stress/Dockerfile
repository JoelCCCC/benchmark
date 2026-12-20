# Stage 1: Build lightweight Go HTTP stress runner
FROM golang:1.22-alpine AS builder

WORKDIR /src
COPY go.mod ./
COPY cmd ./cmd
COPY internal ./internal

RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/couchdb-stress-runner ./cmd/runner

# Stage 2: Extract Grafana k6 binary
FROM grafana/k6:latest AS k6bin

# Stage 3: Minimal Alpine runtime with k6 + Go HTTP runner
FROM alpine:3.20

RUN apk add --no-cache ca-certificates curl

ENV K6_BIN="/usr/local/bin/k6"
ENV SCRIPTS_DIR="/scripts"
ENV PORT="8082"

COPY --from=k6bin /usr/bin/k6 /usr/local/bin/k6
COPY --from=builder /out/couchdb-stress-runner /usr/local/bin/couchdb-stress-runner
COPY scripts /scripts

EXPOSE 8082

ENTRYPOINT ["/usr/local/bin/couchdb-stress-runner"]
