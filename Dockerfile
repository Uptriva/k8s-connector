FROM golang:1.27-alpine AS builder

WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 go build -o /k8s-connector ./cmd/connector

FROM alpine:3.21

RUN adduser -D -u 1000 connector
USER connector

COPY --from=builder /k8s-connector /usr/local/bin/k8s-connector

EXPOSE 9100

ENTRYPOINT ["k8s-connector"]
CMD ["-config", "/etc/k8s-connector/config.yaml"]
