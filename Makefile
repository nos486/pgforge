VERSION ?= 0.1.0-dev
COMMIT  ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)
LDFLAGS := -s -w -X github.com/nos486/pgforge/internal/version.Version=$(VERSION) -X github.com/nos486/pgforge/internal/version.Commit=$(COMMIT)
PG_MAJOR ?= 18
PG_IMAGE ?= pgforge/postgres:$(PG_MAJOR)
# Keep in step with the spec defaults (internal/spec).
NODE_EXPORTER ?= v1.13.1
PG_EXPORTER   ?= v0.21.1
PGB_EXPORTER  ?= v0.12.1
# Optional central logs (monitoring.loki).
LOKI          ?= 3.7.0
ALLOY         ?= v1.22.0
# Optional second backup repository (backup.repo2.type minio).
MINIO         ?= RELEASE.2025-10-15T17-29-55Z

VICTORIAMETRICS ?= v1.159.0
ALERTMANAGER    ?= v0.35.1
# Controller services of deploy/controller/docker-compose.yml.
CONTROLLER_IMAGES = pgforge/registry:2,pgforge/victoria-metrics:stable,pgforge/vmalert:stable,pgforge/alertmanager:latest

BUNDLE_IMAGES = $(PG_IMAGE),pgforge/etcd:3.6,pgforge/haproxy:3.2,pgforge/keepalived:2.3,pgforge/pgbouncer:1.26,pgforge/node-exporter:$(NODE_EXPORTER),pgforge/postgres-exporter:$(PG_EXPORTER),pgforge/pgbouncer-exporter:$(PGB_EXPORTER),pgforge/loki:$(LOKI),pgforge/alloy:$(ALLOY),pgforge/minio:$(MINIO),pgforge/pgforge:$(VERSION),pgforge/pgforge-agent:$(VERSION),$(CONTROLLER_IMAGES)

.PHONY: all build test lint render-example check check-rendered smoke images image-postgres image-postgres-bridge images-controller catalog images-services images-app packages bundle print-bundle-images offline clean

all: lint test build

build:
	CGO_ENABLED=0 go build -trimpath -ldflags "$(LDFLAGS)" -o bin/ ./cmd/...

test:
	go test -race ./...

lint:
	@test -z "$$(gofmt -l .)" || (gofmt -l . && exit 1)
	go vet ./...

render-example: build
	rm -rf rendered && bin/pgforge render -f examples/standard.yaml -o rendered

# Full local verification before pushing (heavier than GitHub CI).
check: lint
	go test -race ./...
	$(MAKE) check-rendered

check-rendered: render-example
	scripts/check-rendered.sh rendered

# Build the postgres image and run the extension smoke test locally.
smoke: image-postgres
	docker run --rm --network none $(PG_IMAGE) pgforge-smoke-test

image-postgres:
	docker build -t $(PG_IMAGE) --build-arg PG_MAJOR=$(PG_MAJOR) images/postgres

# Major-upgrade bridge image: PG_OLD_MAJOR and PG_MAJOR side by side.
image-postgres-bridge:
	test -n "$(PG_OLD_MAJOR)" || { echo "set PG_OLD_MAJOR"; exit 1; }
	docker build -t pgforge/postgres:$(PG_OLD_MAJOR)-to-$(PG_MAJOR) --build-arg PG_MAJOR=$(PG_MAJOR) --build-arg PG_OLD_MAJOR=$(PG_OLD_MAJOR) images/postgres

# The controller image holds the parameter catalog, so on a fresh checkout run
# make image-postgres catalog before this (make offline does it in order).
images: image-postgres images-controller images-services images-app

images-services:
	docker build -t pgforge/etcd:3.6 images/etcd
	docker build -t pgforge/haproxy:3.2 images/haproxy
	docker build -t pgforge/keepalived:2.3 images/keepalived
	docker build -t pgforge/pgbouncer:1.26 images/pgbouncer
	docker build -t pgforge/minio:$(MINIO) --build-arg MINIO_RELEASE=$(MINIO) images/minio
	# Exporters are mirrored from upstream under the pgforge/ names the spec defaults to.
	for p in "quay.io/prometheus/node-exporter:$(NODE_EXPORTER) pgforge/node-exporter:$(NODE_EXPORTER)" \
	         "quay.io/prometheuscommunity/postgres-exporter:$(PG_EXPORTER) pgforge/postgres-exporter:$(PG_EXPORTER)" \
	         "quay.io/prometheuscommunity/pgbouncer-exporter:$(PGB_EXPORTER) pgforge/pgbouncer-exporter:$(PGB_EXPORTER)" \
	         "docker.io/grafana/loki:$(LOKI) pgforge/loki:$(LOKI)" \
	         "docker.io/grafana/alloy:$(ALLOY) pgforge/alloy:$(ALLOY)"; do \
	  set -- $$p; docker pull -q $$1 && docker tag $$1 $$2 || exit 1; done

images-app:
	docker build --target controller -t pgforge/pgforge:$(VERSION) --build-arg VERSION=$(VERSION) --build-arg COMMIT=$(COMMIT) .
	docker build --target agent -t pgforge/pgforge-agent:$(VERSION) --build-arg VERSION=$(VERSION) --build-arg COMMIT=$(COMMIT) .

images-controller:
	for p in "docker.io/library/registry:2 pgforge/registry:2" \
	         "docker.io/victoriametrics/victoria-metrics:$(VICTORIAMETRICS) pgforge/victoria-metrics:stable" \
	         "docker.io/victoriametrics/vmalert:$(VICTORIAMETRICS) pgforge/vmalert:stable" \
	         "docker.io/prom/alertmanager:$(ALERTMANAGER) pgforge/alertmanager:latest"; do \
	  set -- $$p; docker pull -q $$1 && docker tag $$1 $$2 || exit 1; done

# Offline host packages (Docker, chrony, ...) for every supported distribution.
packages:
	scripts/fetch-packages.sh packages

catalog: build
	bin/pgforge catalog gen -image $(PG_IMAGE) -o catalog/pg$(PG_MAJOR).json

# Requires make images catalog packages, and a signing key from: bin/pgforge bundle keygen -out pgforge-signing
bundle: build
	bin/pgforge bundle build -key pgforge-signing.key -pg $(PG_MAJOR) \
	  -bin bin/pgforge,bin/pgforge-agent,bin/pgforge-check -include deploy,docs,examples,packages \
	  -images $(BUNDLE_IMAGES)

print-bundle-images:
	@echo $(BUNDLE_IMAGES)

# Everything a site without internet needs, in one folder: offline/pgforge-VERSION
# (docs/offline.md). Needs only Docker, also on a Mac.
offline:
	scripts/offline-bundle.sh

clean:
	rm -rf bin rendered
