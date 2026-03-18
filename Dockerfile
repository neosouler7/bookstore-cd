# Stage 1: build
FROM golang:1.20-alpine AS builder
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN go build -o bin/collector ./cmd/collector

# Stage 2: minimal runtime image
FROM alpine:3.19
WORKDIR /app
COPY --from=builder /app/bin/collector ./collector
COPY configs/config.yaml ./configs/config.yaml
ENTRYPOINT ["./collector", "-config", "configs/config.yaml"]
