# syntax=docker/dockerfile:1
# One image holds both binaries; compose picks which one to run.

FROM --platform=$BUILDPLATFORM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY . .
ARG TARGETOS TARGETARCH
ARG VERSION=dev
ARG COMMIT=unknown
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath \
      -ldflags "-s -w \
        -X github.com/phantomsk/video-ingestion-pipeline/internal/buildinfo.Version=${VERSION} \
        -X github.com/phantomsk/video-ingestion-pipeline/internal/buildinfo.Commit=${COMMIT}" \
      -o /out/ ./cmd/...

# Static binaries need no libc; distroless has no shell, so the gateway
# ships its own `healthcheck` subcommand.
FROM gcr.io/distroless/static-debian13:nonroot
COPY --from=build /out/ /usr/local/bin/
USER nonroot:nonroot
