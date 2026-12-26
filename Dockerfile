# syntax=docker/dockerfile:1.7

FROM --platform=$BUILDPLATFORM cgr.dev/chainguard/go:latest AS builder

ARG TARGETOS=linux
ARG TARGETARCH=amd64

WORKDIR /src

COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download

COPY cmd/ ./cmd/
COPY internal/ ./internal/

RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags="-s -w" -o /out/icekube ./cmd/icekube

FROM cgr.dev/chainguard/static:latest

COPY --from=builder /out/icekube /usr/local/bin/icekube

USER 65532:65532
EXPOSE 9090

ENTRYPOINT ["/usr/local/bin/icekube"]
CMD ["--config", "/etc/icekube/config.yaml"]
