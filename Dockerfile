# syntax=docker/dockerfile:1
FROM golang:1.24-alpine AS builder
WORKDIR /src
ENV GOPROXY=https://proxy.golang.org,direct
COPY go.mod go.sum* ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/fstore-lake ./cmd/fstore-lake && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/flsql ./cmd/flsql

FROM alpine:3.20
RUN apk add --no-cache ca-certificates tzdata
COPY --from=builder /out/fstore-lake /usr/local/bin/fstore-lake
COPY --from=builder /out/flsql /usr/local/bin/flsql
EXPOSE 9400 5432
ENTRYPOINT ["/usr/local/bin/fstore-lake"]
CMD ["--listen=:9400", "--pg-listen=:5432"]
