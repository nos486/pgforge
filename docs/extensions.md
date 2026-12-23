# Extensions

One action adds an extension, wherever it comes from. In the panel open the cluster's **Extensions**
page and press **Add**; on the command line:

```sh
pgforge extension add -cluster main -db app -reason "HTTP calls from triggers" http
```

It prints the plan, then does what is needed and nothing more:

| The extension | What happens | Restart |
| --- | --- | --- |
| is in the image (postgis, vector, pg_trgm, ...) | `CREATE EXTENSION ... CASCADE` on the primary | none |
| needs a library in `shared_preload_libraries` | the library is added to the list, then as above | rolling |
| is not in the image | the package is found and checked, added to the image, tried, rolled out, then as above | rolling |

`-dry-run` only shows the plan. `pgforge extension list` shows what the cluster has and can turn on at
once, `pgforge extension search -cluster main [TEXT]` what the repositories offer.

## How a package gets to every server

1. **Find.** Uploaded files first, then `apt.postgresql.org` and Timescale's repository, then earlier
   downloads. Libraries the image lacks come from Debian. The controller checks the repositories'
   signatures with the keys inside the cluster's own PostgreSQL image, and every file's checksum.
2. **Build.** Each package becomes one image layer on top of the cluster's image, in the internal
   registry. No Docker and no internet are needed on the servers. The new tag is `<tag>-ext-<hash>`.
3. **Try.** One server, a replica if there is one, starts a throwaway PostgreSQL of the new image with
   the cluster's parameters, without network, and creates the extension. If it asks to be preloaded, the
   trial repeats with its library. If the trial fails, nothing has changed.
4. **Roll out.** The image goes out like a minor update: replicas, a switchover, the old primary.
5. **Create** the extension and record it in the spec.

Because the files are part of the image in the spec, a replica rebuild, a new server, a failover, a
restore and a rollback all use the same files.

## Without internet

On a machine that can reach the controller, then on one with internet, then back:

```sh
pgforge extension profile -cluster main -o image.json
pgforge extension fetch -profile image.json -o ext.tar http pg_hint_plan
pgforge extension upload -reason "offline packages" ext.tar
```

`image.json` lists what the image has, so the archive holds only what is missing. `upload` also takes
one `.deb`, a `.zip` or `.tar` of them, and the plain files of your own extension (`x.control`,
`x--1.0.sql`, `x.so`; add `-pg 18`). Uploads have no repository signature and their code runs inside
PostgreSQL, so only an admin can upload.

`pgforge extension sources` shows and changes where downloads come from: `-proxy URL`,
`-mirror pgdg=URL,debian=URL`, `-off`, `-on`. The controller connects to them directly; a mirror must
serve the original signed files.

## Later

- **Image updates.** A bundle's image gets the added packages on top before it rolls out, and the
  extensions are tried on it first. If they do not work, the update stops before any server changes.
- **Going back to the images of an earlier version** keeps what was added after that version and is in
  use: an extension that a database has, or a library that PostgreSQL loads at its start. The plan
  names what stays, and what leaves the image because nothing uses it. On a DR site everything added
  stays, because its databases cannot be asked.
- **TimescaleDB** keeps a library for each version, and a database needs the one of its own version until
  `ALTER EXTENSION UPDATE` runs in it. When the new image lacks it, PGForge moves the library over from the
  running image, and drops it at the next image change once no database needs it. The plan says so. The same
  happens on the way back to an older image.
- **A lost controller.** The added packages are in no bundle, so the backup server and one database
  server keep a copy of them. A controller whose registry lacks the image puts it back by itself, once
  the bundle with the PostgreSQL image is imported again. Uploads and downloads that are in no
  cluster's current image are not copied.
- **A newer package:** `pgforge extension add -upgrade ... http`, then **Update** on the page
  (`ALTER EXTENSION UPDATE`).
- **Major upgrades** are blocked while the bridge or target image lacks an added extension. Build
  images that have it: `pgforge extension build -base IMAGE -pg 19 -reason TEXT http`.
- **DR sites** have their own image. The plan warns when a site lacks the package; add it there without
  `-db`.
- **Remove:** `pgforge extension remove -cluster main -db app -reason TEXT http`. `-purge` also takes the
  package out of the image, once no database uses it. `-cascade` drops what depends on it.

With four-eyes on, additions that restart servers and removals with `-cascade` or `-purge` need a second
person. Plans never do.

## When it does not work

| Message | Do |
| --- | --- |
| `no package has the extension` | Look with `extension search`; name the package with `-package`, or upload it |
| `nothing was changed; PostgreSQL could not use ...` | The extension does not work with this PostgreSQL version or these parameters; the text is PostgreSQL's own |
| `the image has X` for a dependency | The package needs a newer PostgreSQL minor than the image: install a newer bundle first |
| `the agent cannot try extensions` | Upgrade the agents to the controller's version |
| `can be put back once the bundle ... is imported again` | The registry is new: push the bundle the cluster runs under Updates; the rest follows within a minute |
| `the cluster's PostgreSQL image is not in the internal registry` | Push the bundle the cluster runs under Updates |

`PGFORGE_IT_EXT_IMAGE=pgforge/postgres:<tag> go test ./internal/controller -run TestExtensionsWithRealImage -v`
checks the whole path up to the trial against the real repositories.
