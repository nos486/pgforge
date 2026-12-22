# pgforge/minio: MinIO built from the upstream source tag (upstream no longer
# publishes container images) with the fixed UID 1006 (plan §4.3). It is the
# S3 store of the optional second pgBackRest repository (backup.repo2).
ARG MINIO_RELEASE=RELEASE.2025-10-15T17-29-55Z
FROM --platform=$BUILDPLATFORM golang:1.25-trixie AS build
ARG MINIO_RELEASE
ARG TARGETOS TARGETARCH
RUN git clone --depth 1 --branch "${MINIO_RELEASE}" https://github.com/minio/minio /src
WORKDIR /src
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -trimpath -tags kqueue \
      -ldflags "-s -w -X github.com/minio/minio/cmd.ReleaseTag=${MINIO_RELEASE}" -o /out/minio .

FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/* \
 && groupadd -r -g 1006 minio && useradd -r -u 1006 -g 1006 -d /data -s /usr/sbin/nologin minio \
 && install -d -o 1006 -g 1006 -m 0750 /data
COPY --from=build /out/minio /usr/local/bin/minio
USER 1006:1006
EXPOSE 9000
ENTRYPOINT ["minio"]
CMD ["server", "/data"]
