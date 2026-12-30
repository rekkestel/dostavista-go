FROM golang:1.22-alpine AS builder
WORKDIR /src
COPY go.mod ./
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -trimpath -o /out/bot ./main.go

FROM alpine:3.20
RUN apk add --no-cache ca-certificates && mkdir -p /app/data
WORKDIR /app
COPY --from=builder /out/bot /app/bot
ENV PORT=3000
ENV DATA_PATH=/app/data/data.json
EXPOSE 3000
CMD ["/app/bot"]
