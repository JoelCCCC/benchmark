# Stage 1: Build statically linked Go binary
FROM golang:1.22-alpine AS builder

WORKDIR /src
COPY go.mod go.sum* ./
RUN go mod download

COPY cmd ./cmd
COPY internal ./internal

RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/orchestrator ./cmd/orchestrator

# Stage 2: Minimal runtime container
FROM alpine:3.20

RUN apk add --no-cache ca-certificates curl

COPY --from=builder /out/orchestrator /usr/local/bin/orchestrator

EXPOSE 8080

ENTRYPOINT ["/usr/local/bin/orchestrator"]
