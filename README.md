# spark-reprocess

This is experimental, largely coded by Claude. Proceed with that understanding.

Reprocesses the geography and taxonomy of every record in an Iceberg occurrence table. It combines
[spark-geocode](https://github.com/timrobertson100/spark-geocode) and
[spark-taxonomy](https://github.com/timrobertson100/spark-taxonomy) in one Spark job. Two sidecar containers run
next to every executor: [geocode-ws](https://github.com/gbif/geocode) for reverse geocoding and
[matching-ws](https://github.com/gbif/matching-ws) for name matching. Spark handles the parallelism, retries and
Iceberg I/O, and the sidecars do the lookups.

```
<source table>
  ├─ geocode:  distinct (v_decimallatitude, v_decimallongitude, v_country), keyed by geocodeKey    ┐ run at the
  │            → not yet in --geocode-table with --geocoder-version → geocode-ws → append         │ same time
  ├─ taxonomy: distinct (v_kingdom … v_scientificname …), keyed by classificationKey               │
  │            → not yet in --taxonomy-table with --matcher-version → matching-ws → append        ┘
  └─ join:     every record → compute both keys → left join both lookup tables
               → replace --target-table: one row per record
```

## Why distinct lookups and a join, not a cache per row

There are far fewer distinct values than records. In production, `prod_b.occurrence` has 403M distinct
coordinate/country values, and computing them takes about 4 minutes. Rows are not grouped by coordinate or name,
so an in-memory cache per executor would get few hits. Looking up every row would mean billions of requests, and
for taxonomy that is the slow sidecar.

The lookup tables are also a cache that lasts between runs. A rerun computes the distinct values again, which is
cheap, and looks up only those it has not seen with this version. The tables have the same schema and keys as
the spark-geocode and spark-taxonomy output tables, so the manifests point at those tables
(`iceberg.tim.geocode`, `iceberg.tim.taxonomy_match`) and reuse what those jobs have already looked up. If the
source has not changed since, the lookups find nothing new and the run is almost only the join.

## Code

| package | |
|---|---|
| `org.gbif.reprocess` | `ReprocessJob` (main class: runs the lookups concurrently, then the join), `ReprocessConfig` (arguments), `Lookup` (bringing a lookup table up to date), `SourceColumns` (verbatim columns and keys) |
| `org.gbif.reprocess.geocode` | `Geocoding` (the geocode step: distinct coordinates, keys, results for the join), with the geocode-ws client, response mapping and table schema from spark-geocode |
| `org.gbif.reprocess.taxonomy` | `Matching` (the taxonomy step), with the matching-ws client, response mapping and table schema from spark-taxonomy |

## Build

```bash
mvn package
```

The tests include `ReprocessJobTest`, which runs all three steps against a local Iceberg catalog. Small stub HTTP
servers stand in for the two sidecars. The test also checks that a rerun makes no lookups.

## Run

The job runs on Kubernetes as a Stackable `SparkApplication`: `manifest.yaml` for test and `manifest-prod.yaml`
for production. `run.sh` and `run-prod.sh` build the jar, copy it to HDFS and (re)apply the manifest:

```bash
./run.sh        # test
./run-prod.sh   # production
```

Job arguments go in the manifest's `args` list.

### Database credentials (one-time, per namespace)

geocode-ws connects to PostGIS at start-up, to load the centroids layer. The manifests contain no database host,
user or password. The sidecar reads `GEOCODE_DB_URL`, `GEOCODE_DB_USERNAME` and `GEOCODE_DB_PASSWORD` from the
Secret `geocode-ws-db`, the same one spark-geocode uses. It already exists in `test` and `production`. To create
it in another namespace (never commit it):

```bash
kubectl --context test -n test create secret generic geocode-ws-db \
  --from-literal=GEOCODE_DB_URL='jdbc:postgresql://<host>/<db>?ApplicationName=geocode-ws' \
  --from-literal=GEOCODE_DB_USERNAME='<user>' \
  --from-literal=GEOCODE_DB_PASSWORD='<password>'
```

### The sidecars

Each executor pod has two sidecar containers on the pod's shared network:

| sidecar | URL | image |
|---|---|---|
| geocode-ws | `http://localhost:8080` (actuator on 8081) | `docker-mirror.gbif.org/gbif/geocode-ws:2.0.7-x` |
| matching-ws | `http://localhost:8090` | `docker-mirror.gbif.org/matching-ws:xcol-amd64-316691-20261127-180316` |

matching-ws listens on 8080 by default, which would clash with geocode-ws. The manifests set `SERVER_PORT=8090`,
which the image passes to Spring Boot as `--server.port`. The details of each sidecar are as in the two projects
(see their READMEs). In short:

- **geocode-ws** reads shapefiles from an NFS volume (`storage.gbif.org:/mnt/large/maps/geocode/layers`, read-only
  at `/data/layers`). It needs an `emptyDir` at `/app/tmp`, because Stackable runs the pod as UID 1000 rather than
  the image's 10001. It loads its layers in a few minutes. It needs 20Gi of memory, 16 GB of which is heap for GADM.
- **matching-ws** opens its index in about 10 s. On a fresh node, pulling the 4 GB image takes longer. It runs
  with `-Xmx4g` and memory-maps a ~1.9 GB index, so 8Gi is enough. It is CPU-bound: a sidecar does roughly 100
  lookups/s per core. The manifests turn off its per-request INFO log line.
- **Start-up:** the first task of each lookup on an executor waits, up to `--service-timeout-minutes`, until its
  sidecar answers.
- **Versions:** keep `--geocoder-version` and `--matcher-version` in step with the image tags (and the
  shapefiles). Reruns with the same labels only look up new values. New labels look everything up again, into a
  new partition of the lookup table.
- **Failures:** connection errors and 5xx/429 responses are retried (`--request-retries`). If they persist, the
  task fails, so nothing partial is committed. A 4xx, or a 5xx that persists, for one value is stored in that
  lookup's `error` column, and the job carries on. Executor pods are not restarted, so if a sidecar dies, its
  executor's tasks fail and Spark retries them elsewhere.

### Sizing

- **Concurrent lookups:** the two lookups run as two Spark jobs at the same time, in separate FAIR scheduler pools
  (`spark.scheduler.mode=FAIR`), so both sidecars are busy at once. Each task makes one request at a time, so the
  number of a lookup's tasks on an executor is the load on its sidecar. FAIR only shares task slots as tasks
  finish, so `--taxonomy-partitions` is kept small (test 24, prod 144). That caps the taxonomy tasks and leaves the
  other slots to geocode. With 200 partitions on test, the taxonomy lookup took every slot and left geocode-ws
  idle. When one lookup finishes, the other gets all the slots.
- **CPU:** the geocode lookup has by far the most keys (test, first run: 141.6M coordinates against 4.7M
  classifications). geocode-ws is CPU-bound at ~1.5k lookups/s per core, so it gets the most. Pod requests
  (Spark + geocode-ws + matching-ws): test 4 + 8 + 4 = 16, prod 8 + 16 + 8 = 32. Spark's CPU limit is twice its request, so it can burst when the sidecars are idle,
  as they are during the join.
- **Memory:** the Spark container's limit is `spark.executor.memory` + `spark.executor.memoryOverhead` (test
  8G + 4g, prod 16G + 10g). The overhead is explicit: spark-geocode was OOMKilled with the default 25%, and in
  production with 6g for 24 tasks. The pod totals are 40Gi (test) and 54Gi (prod).
- **The join** shuffles every record twice: once for each lookup table. It shuffles only the id, any
  `--keep-columns` and the keys, plus the first lookup's struct on the second shuffle. Keep `--keep-columns` short,
  because the shuffle goes to each executor's 100Gi local volume. `spark.sql.shuffle.partitions` is set high (test
  1000, prod 4000), and AQE coalesces partitions that turn out small. Records with nothing to look up (no valid
  coordinates, or no classification) have a null key. That would put them all in one join partition, so for the
  join their key is replaced by `"~" + id`, which matches nothing.

## Output table

`--target-table` is replaced on each run (`CREATE OR REPLACE`), with one row per source record:

| column | notes |
|---|---|
| `--id-column` (`gbifid`) and any `--keep-columns` | copied from the source |
| geocodeKey | key of the record's verbatim coordinates and country, as in the geocode lookup table; null when the coordinates are missing, not numbers, or out of range (never looked up) |
| classificationKey | key of the record's verbatim classification, as in the taxonomy lookup table; null when all its values are blank |
| geocode | `struct`: the geocode lookup for this record (decimalLatitude, decimalLongitude, countryCode, countryCodes, political … centroid and their ids, centroidDistance, error, geocoderVersion); null when there was nothing to look up |
| taxonomy | `struct`: the taxonomy match (usageKey, scientificName, … acceptedUsageKey, matchType, confidence, issues, kingdom … speciesKey, error, matcherVersion); null when there was nothing to match |
| processedTs | when the job ran |

For example: `SELECT gbifid, geocode.countryCode, taxonomy.speciesKey FROM iceberg.tim.processed`.

Two large arrays are not copied: the geocode `locations` (the full response) and the taxonomy `classification`.
They stay in the lookup tables, which join on `geocodeKey` / `classificationKey` (filter on the version). The
lookup table columns are documented in the spark-geocode and spark-taxonomy READMEs.

## Arguments

| arg | default |
|---|---|
| `--source-table` | required |
| `--target-table` | required for the join step; replaced |
| `--steps` | `geocode,taxonomy,join`; any subset, e.g. `join` when the lookup tables are complete, or `geocode,taxonomy` to only fill them |
| `--column-prefix` | `v_`: the verbatim columns are `v_decimallatitude`, `v_kingdom`, … (matched case-insensitively). The coordinate columns are required; other missing ones are treated as null |
| `--id-column` | `gbifid` |
| `--keep-columns` | none; comma-separated source columns to copy to the output |
| `--geocode-table` | required; created if missing |
| `--geocoder-version` | required; label for the geocoder and its layers |
| `--geocode-layers` | the service's defaults; otherwise a comma-separated list, e.g. `Political,Continent,GADM,MR` |
| `--geocode-service-url` | `http://localhost:8080` |
| `--geocode-partitions` | 200; tasks for the geocode lookup |
| `--taxonomy-table` | required; created if missing |
| `--matcher-version` | required; label for the matcher and its index |
| `--taxonomy-service-url` | `http://localhost:8090` |
| `--taxonomy-partitions` | 200; tasks for the taxonomy lookup |
| `--service-timeout-minutes` | 20 |
| `--request-retries` | 5 |
| `--limit` | none; for trial runs, look up at most N new values per lookup table (the join still covers every record) |
