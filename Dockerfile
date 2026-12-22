# pgforge/pgforge and pgforge/pgforge-agent images (plan §1b.3).
# Build: docker build --target controller -t pgforge/pgforge:<ver> .
#        docker build --target agent      -t pgforge/pgforge-agent:<ver> .
# Compiled on the build machine's own platform for the target platform, so a
# Mac with Apple silicon does not emulate the compiler.
FROM --platform=$BUILDPLATFORM golang:1.26-trixie AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=0.1.0-dev
ARG COMMIT=unknown
ARG TARGETOS TARGETARCH
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -trimpath \
      -ldflags "-s -w -X github.com/nos486/pgforge/internal/version.Version=${VERSION} -X github.com/nos486/pgforge/internal/version.Commit=${COMMIT}" \
      -o /out/ ./cmd/...

# The programs alone, for scripts/offline-bundle.sh:
#   docker build --target bin --platform darwin/arm64 --output bin .
FROM scratch AS bin
COPY --from=build /out/ /

FROM debian:trixie-slim AS controller
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates tzdata \
 && rm -rf /var/lib/apt/lists/* \
 && groupadd -r -g 1010 pgforge && useradd -r -u 1010 -g 1010 -d /app/pgforge -s /usr/sbin/nologin pgforge
COPY --from=build /out/pgforge /usr/local/bin/pgforge
COPY compat.yaml /app/pgforge/config/compat.yaml
COPY catalog/ /app/pgforge/config/catalog/
USER 1010:1010
EXPOSE 8443
ENTRYPOINT ["/usr/local/bin/pgforge"]
CMD ["serve"]

FROM docker:29-cli AS dockercli

FROM debian:trixie-slim AS agent
# nftables loads the default firewall backend; dbus-send reloads firewalld on RHEL (plan §5b.4).
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates netbase nftables dbus-bin \
 && rm -rf /var/lib/apt/lists/*
# The agent drives the host's Docker through the mounted socket (compose projects under /app).
COPY --from=dockercli /usr/local/bin/docker /usr/local/bin/docker
COPY --from=dockercli /usr/local/libexec/docker/cli-plugins/docker-compose /usr/local/libexec/docker/cli-plugins/docker-compose
COPY --from=build /out/pgforge-agent /usr/local/bin/pgforge-agent
ENTRYPOINT ["/usr/local/bin/pgforge-agent"]
