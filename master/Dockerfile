FROM golang:1.21-alpine AS builder

WORKDIR /app

RUN apk add --no-cache git ca-certificates tzdata

COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=linux go build -a -installsuffix cgo -o pulsar-master ./cmd/master

FROM alpine:latest

RUN apk --no-cache add ca-certificates tzdata

WORKDIR /root/

COPY --from=builder /app/pulsar-master .
COPY web/static /root/web/static

ENV STATIC_FILE_PATH=/root/web/static

EXPOSE 8000

CMD ["./pulsar-master"]
