# syntax=docker/dockerfile:1@sha256:572cebbc2b15e6f84c077742952674889cb63cd5e9b80abdffcbe587b6f19183

ARG GO_VERSION=1.26

FROM golang:${GO_VERSION}-alpine@sha256:d8fb4fff81351d1107e8cf6e1e542e556dcb78bb55e70631c65813e4a4e685dd AS builder
WORKDIR /app
ENV CGO_ENABLED=0 \
    GOCACHE=/app/.cache/go-build

RUN apk add --no-cache ca-certificates=20261020-r0

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN mkdir -p $GOCACHE && go build -o /app/bin/server ./cmd/server

FROM alpine:3.25@sha256:69447917796609cfd4bc55d0e4989e311549510ca3c5ee4eb768e25dce5f78bc
WORKDIR /app
# Upgrade first: a base digest lags the fixes, and the image scan fails on any fixable HIGH finding.
RUN apk upgrade --no-cache
RUN addgroup -S -g 1000 app && adduser -S -u 1000 -G app app
RUN apk add --no-cache ca-certificates=20261020-r0
COPY --from=builder /app/bin/server /usr/local/bin/server
USER 1000:1000
EXPOSE 4000 9090
ENTRYPOINT ["/usr/local/bin/server"]
