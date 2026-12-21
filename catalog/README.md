# Parameter catalogs

`pg<major>.json` files are generated from the exact `pgforge/postgres` image
(plan §8b.2), never written by hand:

```sh
make image-postgres
pgforge catalog gen -image pgforge/postgres:18 -o catalog/pg18.json
```

CI regenerates the catalog on every image build and uploads it as an artifact.
