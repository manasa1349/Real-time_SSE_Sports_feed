FROM golang:1.21-alpine AS builder

WORKDIR /build
COPY go.mod ./
RUN go mod download
COPY main.go ./
RUN CGO_ENABLED=0 GOOS=linux go build -o server .

FROM alpine:3.19
RUN apk add --no-cache curl
WORKDIR /app
COPY --from=builder /build/server .
COPY --from=builder /build/server /app/server

EXPOSE 8080
CMD ["/app/server"]
