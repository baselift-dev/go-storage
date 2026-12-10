FROM golang:1.25-alpine@sha256:1ae0735f00daffa3aaf1363a5184c0d2dc55c78e3db4ec70241cdac97bf84b59 AS build

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags='-s -w' -o /out/storage-api ./cmd/storage-api && \
    CGO_ENABLED=0 go build -trimpath -ldflags='-s -w' -o /out/storage-worker ./cmd/storage-worker && \
    CGO_ENABLED=0 go build -trimpath -ldflags='-s -w' -o /out/storage-migrate ./cmd/storage-migrate

FROM alpine:3.24@sha256:28bd5fe8b56d1bd048e5babf5b10710ebe0bae67db86916198a6eec434943f8b

ARG ACCEPTANCE_SOURCE_SHA256=unspecified
LABEL io.go-storage.acceptance.source-sha256=$ACCEPTANCE_SOURCE_SHA256

RUN apk upgrade --no-cache && \
    apk add --no-cache ca-certificates && \
    addgroup -S -g 101 storage && \
    adduser -S -D -H -u 100 -G storage storage && \
    mkdir -p /var/lib/storage && chown storage:storage /var/lib/storage
COPY --from=build /out/storage-api /usr/local/bin/storage-api
COPY --from=build /out/storage-worker /usr/local/bin/storage-worker
COPY --from=build /out/storage-migrate /usr/local/bin/storage-migrate
USER 100:101
EXPOSE 5000 5001
ENTRYPOINT ["/usr/local/bin/storage-api"]
