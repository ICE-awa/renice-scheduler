FROM golang:1.26-alpine AS builder

WORKDIR /app

ENV GOPROXY=https://goproxy.cn,direct
ENV GOSUMDB=sum.golang.google.cn

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN go build -o scheduler ./cmd/scheduler
RUN go build -o worker ./cmd/worker

FROM alpine:3.23.3

WORKDIR /app
COPY --from=builder /app/scheduler .
COPY --from=builder /app/worker .

CMD ["./scheduler"]