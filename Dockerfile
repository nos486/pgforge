# pgfort/pgfort and pgfort/pgfort-agent images (plan §1b.3).
# Build: docker build --target controller -t pgfort/pgfort:<ver> .
#        docker build --target agent      -t pgfort/pgfort-agent:<ver> .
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
      -ldflags "-s -w -X github.com/nos486/pgfort/internal/version.Version=${VERSION} -X github.com/nos486/pgfort/internal/version.Commit=${COMMIT}" \
      -o /out/ ./cmd/...

# The programs alone, for scripts/offline-bundle.sh:
#   docker build --target bin --platform darwin/arm64 --output bin .
FROM scratch AS bin
COPY --from=build /out/ /

FROM debian:trixie-slim AS controller
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates tzdata \
 && rm -rf /var/lib/apt/lists/* \
 && groupadd -r -g 1010 pgfort && useradd -r -u 1010 -g 1010 -d /app/pgfort -s /usr/sbin/nologin pgfort
COPY --from=build /out/pgfort /usr/local/bin/pgfort
COPY LICENSE NOTICE THIRD_PARTY_LICENSES.txt /usr/share/doc/pgfort/
COPY compat.yaml /app/pgfort/config/compat.yaml
COPY catalog/ /app/pgfort/config/catalog/
USER 1010:1010
EXPOSE 8443
ENTRYPOINT ["/usr/local/bin/pgfort"]
CMD ["serve"]

FROM docker:29-cli AS dockercli

FROM debian:trixie-slim AS agent
# nftables loads the default firewall backend; dbus-send reloads firewalld on RHEL (plan §5b.4).
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates netbase nftables dbus-bin \
 && rm -rf /var/lib/apt/lists/*
# The agent drives the host's Docker through the mounted socket (compose projects under /app).
COPY --from=dockercli /usr/local/bin/docker /usr/local/bin/docker
COPY --from=dockercli /usr/local/libexec/docker/cli-plugins/docker-compose /usr/local/libexec/docker/cli-plugins/docker-compose
COPY --from=build /out/pgfort-agent /usr/local/bin/pgfort-agent
COPY LICENSE NOTICE THIRD_PARTY_LICENSES.txt /usr/share/doc/pgfort/
ENTRYPOINT ["/usr/local/bin/pgfort-agent"]
