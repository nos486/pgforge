# Development and testing

Tests run in two layers so GitHub CI stays light and fast:

| Where | What | Time |
| --- | --- | --- |
| **GitHub CI** (every push and PR, `ci.yml`) | Go only: `gofmt`, `go vet`, unit tests, build, render the example cluster. No Docker, no package installs | ~1 minute |
| **Local** (`make check`) | All of the above with `-race`, plus rendered-config checks with the real tools: `nft -c`, `docker compose config`, `patroni --validate-config`, `haproxy -c`, `promtool` (alert rules, scrape jobs, exporter TLS) and `amtool`, and a real firewall load/rollback/confirm round trip in a throwaway network namespace. Missing tools are skipped with a notice | a few minutes |
| **Local** (`make smoke`) | Build the postgres image and run the extension smoke test (TimescaleDB, PostGIS on a hypertable, pg_cron, ...) | long |
| **GitHub, manual or `v*` tag only** (`images.yml`) | Same image build, smoke test and catalog generation, with layer caching | long, release only |

```sh
make check      # before every push
make smoke      # when the postgres image changes
```
