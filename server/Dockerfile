# Build
FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /out/server ./cmd/server \
 && CGO_ENABLED=0 go build -trimpath -o /out/replay ./cmd/replay

# Run
FROM alpine:3.21
RUN adduser -D -u 10001 app
COPY --from=build /out/server /out/replay /usr/local/bin/
USER app
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/server"]
