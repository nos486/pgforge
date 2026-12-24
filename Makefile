VERSION ?= 0.1.0-dev
COMMIT  ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)
LDFLAGS := -s -w -X github.com/nos486/pgfort/internal/version.Version=$(VERSION) -X github.com/nos486/pgfort/internal/version.Commit=$(COMMIT)
PG_MAJOR ?= 18
PG_IMAGE ?= pgfort/postgres:$(PG_MAJOR)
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
CONTROLLER_IMAGES = pgfort/registry:2,pgfort/victoria-metrics:stable,pgfort/vmalert:stable,pgfort/alertmanager:latest

BUNDLE_IMAGES = $(PG_IMAGE),pgfort/etcd:3.6,pgfort/haproxy:3.2,pgfort/keepalived:2.3,pgfort/pgbouncer:1.26,pgfort/node-exporter:$(NODE_EXPORTER),pgfort/postgres-exporter:$(PG_EXPORTER),pgfort/pgbouncer-exporter:$(PGB_EXPORTER),pgfort/loki:$(LOKI),pgfort/alloy:$(ALLOY),pgfort/minio:$(MINIO),pgfort/pgfort:$(VERSION),pgfort/pgfort-agent:$(VERSION),$(CONTROLLER_IMAGES)

.PHONY: licenses all build test lint render-example check check-rendered smoke images image-postgres image-postgres-bridge images-controller catalog images-services images-app packages bundle print-bundle-images offline clean

all: lint test build

build:
	CGO_ENABLED=0 go build -trimpath -ldflags "$(LDFLAGS)" -o bin/ ./cmd/...

test:
	go test -race ./...

lint:
	@test -z "$$(gofmt -l .)" || (gofmt -l . && exit 1)
	go vet ./...

render-example: build
	rm -rf rendered && bin/pgfort render -f examples/standard.yaml -o rendered

# Full local verification before pushing (heavier than GitHub CI).
check: lint
	go test -race ./...
	$(MAKE) check-rendered

check-rendered: render-example
	scripts/check-rendered.sh rendered

# The licenses of what is compiled in; run it after a change to go.mod.
licenses:
	scripts/third-party-licenses.sh

# Build the postgres image and run the extension smoke test locally.
smoke: image-postgres
	docker run --rm --network none $(PG_IMAGE) pgfort-smoke-test

image-postgres:
	docker build -t $(PG_IMAGE) --build-arg PG_MAJOR=$(PG_MAJOR) images/postgres

# Major-upgrade bridge image: PG_OLD_MAJOR and PG_MAJOR side by side.
image-postgres-bridge:
	test -n "$(PG_OLD_MAJOR)" || { echo "set PG_OLD_MAJOR"; exit 1; }
	docker build -t pgfort/postgres:$(PG_OLD_MAJOR)-to-$(PG_MAJOR) --build-arg PG_MAJOR=$(PG_MAJOR) --build-arg PG_OLD_MAJOR=$(PG_OLD_MAJOR) images/postgres

# The controller image holds the parameter catalog, so on a fresh checkout run
# make image-postgres catalog before this (make offline does it in order).
images: image-postgres images-controller images-services images-app

images-services:
	docker build -t pgfort/etcd:3.6 images/etcd
	docker build -t pgfort/haproxy:3.2 images/haproxy
	docker build -t pgfort/keepalived:2.3 images/keepalived
	docker build -t pgfort/pgbouncer:1.26 images/pgbouncer
	docker build -t pgfort/minio:$(MINIO) --build-arg MINIO_RELEASE=$(MINIO) images/minio
	# Exporters are mirrored from upstream under the pgfort/ names the spec defaults to.
	for p in "quay.io/prometheus/node-exporter:$(NODE_EXPORTER) pgfort/node-exporter:$(NODE_EXPORTER)" \
	         "quay.io/prometheuscommunity/postgres-exporter:$(PG_EXPORTER) pgfort/postgres-exporter:$(PG_EXPORTER)" \
	         "quay.io/prometheuscommunity/pgbouncer-exporter:$(PGB_EXPORTER) pgfort/pgbouncer-exporter:$(PGB_EXPORTER)" \
	         "docker.io/grafana/loki:$(LOKI) pgfort/loki:$(LOKI)" \
	         "docker.io/grafana/alloy:$(ALLOY) pgfort/alloy:$(ALLOY)"; do \
	  set -- $$p; docker pull -q $$1 && docker tag $$1 $$2 || exit 1; done

images-app:
	docker build --target controller -t pgfort/pgfort:$(VERSION) --build-arg VERSION=$(VERSION) --build-arg COMMIT=$(COMMIT) .
	docker build --target agent -t pgfort/pgfort-agent:$(VERSION) --build-arg VERSION=$(VERSION) --build-arg COMMIT=$(COMMIT) .

images-controller:
	for p in "docker.io/library/registry:2 pgfort/registry:2" \
	         "docker.io/victoriametrics/victoria-metrics:$(VICTORIAMETRICS) pgfort/victoria-metrics:stable" \
	         "docker.io/victoriametrics/vmalert:$(VICTORIAMETRICS) pgfort/vmalert:stable" \
	         "docker.io/prom/alertmanager:$(ALERTMANAGER) pgfort/alertmanager:latest"; do \
	  set -- $$p; docker pull -q $$1 && docker tag $$1 $$2 || exit 1; done

# Offline host packages (Docker, chrony, ...) for every supported distribution.
packages:
	scripts/fetch-packages.sh packages

catalog: build
	bin/pgfort catalog gen -image $(PG_IMAGE) -o catalog/pg$(PG_MAJOR).json

# Requires make images catalog packages, and a signing key from: bin/pgfort bundle keygen -out pgfort-signing
bundle: build
	bin/pgfort bundle build -key pgfort-signing.key -pg $(PG_MAJOR) \
	  -bin bin/pgfort,bin/pgfort-agent,bin/pgfort-check -include deploy,docs,examples,packages \
	  -images $(BUNDLE_IMAGES)

print-bundle-images:
	@echo $(BUNDLE_IMAGES)

# Everything a site without internet needs, in one folder: offline/pgfort-VERSION
# (docs/offline.md). Needs only Docker, also on a Mac.
offline:
	scripts/offline-bundle.sh

clean:
	rm -rf bin rendered
