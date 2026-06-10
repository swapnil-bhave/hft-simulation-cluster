# Multi-stage build container to link up with C-dependent Kafka network binaries
FROM golang:1.21 AS build-env
RUN apt-get update && apt-get install -y gcc g++ librdkafka-dev

WORKDIR /build
COPY main.go .
COPY go.mod .

RUN go mod tidy
RUN CGO_ENABLED=1 GOOS=linux go build -o go-scalper main.go

FROM ubuntu:22.04
RUN apt-get update && apt-get install -y librdkafka1 && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY --from=build-env /build/go-scalper .

ENTRYPOINT ["./go-scalper"]

