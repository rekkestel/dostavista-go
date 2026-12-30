FROM golang:1.23-alpine AS builder
WORKDIR /src
COPY go.mod ./
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -trimpath -o /out/dostavista_fast .

FROM alpine:3.20
RUN apk add --no-cache ca-certificates && mkdir -p /app/data
WORKDIR /app
COPY --from=builder /out/dostavista_fast /app/dostavista_fast
ENV PORT=3000
ENV DATA_PATH=/app/data/data.json
EXPOSE 3000
CMD ["/app/dostavista_fast"]
