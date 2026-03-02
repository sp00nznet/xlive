FROM golang:1.21-alpine AS builder
WORKDIR /src
COPY go.mod .
COPY server/ server/
RUN cd server && go build -o /xlive-relay .

FROM alpine:latest
RUN apk add --no-cache ca-certificates
COPY --from=builder /xlive-relay /usr/local/bin/xlive-relay
EXPOSE 36000 36001
ENTRYPOINT ["xlive-relay"]
