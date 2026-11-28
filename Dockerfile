FROM golang:1.26-alpine AS builder

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/crucible-api ./cmd/api && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/crucible-worker ./cmd/worker

FROM alpine:3.20 AS api

RUN apk add --no-cache ca-certificates && \
    addgroup -S crucible && adduser -S -G crucible crucible

COPY --from=builder /out/crucible-api /usr/local/bin/crucible-api

USER crucible
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/crucible-api"]

FROM alpine:3.20 AS worker

RUN apk add --no-cache ca-certificates

COPY --from=builder /out/crucible-worker /usr/local/bin/crucible-worker

USER root
ENTRYPOINT ["/usr/local/bin/crucible-worker"]
