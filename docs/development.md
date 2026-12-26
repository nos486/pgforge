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

## Texts, languages and themes of the panel

The panel is written in English. `ui/i18n.js` translates what is on the page, and what appears on it later, from the
list in `ui/fa.js`: one entry a line, the English text and the Persian one. `{0}`, `{1}` stand for what the panel fills
in, at most ten in one text. A text without an entry stays English, so a new text never breaks a page; add its line to
`fa.js` in the same change. `go test ./internal/controller -run Persian` checks the list, the menu, the tabs and the
explanations.

A script that compares a text on the page must use `sourceText(element)`, which gives the English text back. Names,
SQL, commands and logs are not translated: put them in `<code>` or `<pre>`, or set `translate="no"`. The runbooks are
written in English only.

The how-to guides (`guides.html`) are `ui/guides/NAME.en.md` and `NAME.fa.md`, listed in `ui/guides.js`. A line
`![text](picture)` is a picture and `[1]` is the number of a mark in it. After a change to a page that is in a picture,
take the pictures again with `scripts/guide-pictures/shoot.js`; it needs no real servers. `scripts/guide-pictures/pdf.js` then
writes the PDF files in `docs/guides` again. `go test
./internal/controller -run Guides` finds a button that has another name now, and a missing or unused picture.

Colours are the variables at the top of `ui/app.css`, once for light and once for dark. Write margins and sides as
`inline-start` and `inline-end`, not left and right, so that they turn around in Persian.

Every request shows the bar at the top (`ui/busy.js`), and the button that started it shows that it works. Wrap an
action of several requests in `whileBusy(button, action)`.

## Release

`release.yml` builds the ready-made download on GitHub. It needs the signing key once, as the repository secret
`PGFORT_SIGNING_KEY` (Settings > Secrets and variables > Actions): the content of `pgfort-signing.key`. Use the key
that the panels in use were installed with, and keep a copy of the file in a safe place. Without one yet:
`go run ./cmd/pgfort bundle keygen -out pgfort-signing`. Whoever may change workflows in the repository can use the
key, so give write access only to people who may sign a release.

1. Actions > release > Run workflow, with the version, for example `0.2.0`.
2. The files wait in a draft under Releases, which only maintainers see. Try them on a test server.
3. Publish the draft. This creates the tag `v0.2.0` and makes the download public.
