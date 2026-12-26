# syntax=docker/dockerfile:1

# Parameterized builder and runtime base images (Decision X).
# Development builds default to versioned tags; release qualification MUST
# override both build args with verified immutable @sha256:<digest> references
# enforced by scripts/release-preflight.sh.
ARG GO_BUILDER_IMAGE=golang:1.27.5-bookworm
ARG RUNTIME_BASE_IMAGE=debian:bookworm-slim

FROM ${GO_BUILDER_IMAGE} AS build

ARG BUILD_VERSION=dev
ARG GIT_COMMIT=unknown
ARG BUILD_TIME=unknown

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download && go mod verify

COPY cmd ./cmd
COPY internal ./internal
COPY migrations ./migrations

RUN CGO_ENABLED=0 go build -trimpath \
    -ldflags "-s -w \
      -X github.com/PenHsuanWang/event-works/internal/bootstrap.BuildVersion=${BUILD_VERSION} \
      -X github.com/PenHsuanWang/event-works/internal/bootstrap.GitCommit=${GIT_COMMIT} \
      -X github.com/PenHsuanWang/event-works/internal/bootstrap.BuildTime=${BUILD_TIME}" \
    -o /out/eventworks ./cmd/eventworks

FROM ${RUNTIME_BASE_IMAGE}

ARG BUILD_VERSION=dev
ARG GIT_COMMIT=unknown
ARG BUILD_TIME=unknown
ARG RUNTIME_BASE_IMAGE=debian:bookworm-slim

# Preserve trusted CA certificates for governed HTTPS JWKS, PostgreSQL verify-full TLS,
# Kafka TLS, and OTLP TLS connections. Note: Debian apt repositories are mutable;
# capture actual OS package inventory and Syft SPDX SBOM during release qualification.
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY --from=build /out/eventworks /usr/local/bin/eventworks

LABEL org.opencontainers.image.title="EventWorks" \
      org.opencontainers.image.description="Domain-agnostic Go REST-to-Kafka durable job backend" \
      org.opencontainers.image.source="https://github.com/PenHsuanWang/event-works" \
      org.opencontainers.image.version="${BUILD_VERSION}" \
      org.opencontainers.image.revision="${GIT_COMMIT}" \
      org.opencontainers.image.created="${BUILD_TIME}" \
      org.opencontainers.image.base.name="${RUNTIME_BASE_IMAGE}"

USER 65532:65532

ENV EVENTWORKS_HTTP_ADDR=:8080 \
    EVENTWORKS_BUSINESS_ENABLED=false

EXPOSE 8080

ENTRYPOINT ["/usr/local/bin/eventworks"]
