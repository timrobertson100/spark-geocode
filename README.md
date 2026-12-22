# spark-geocode

This is experimental, largely coded by Claude. Proceed with that understanding.

Reverse geocodes the verbatim coordinates of every record in an Iceberg table against
[geocode-ws](https://github.com/gbif/geocode), which runs as a sidecar container next to every Spark executor.
The lookup returns the political areas, continent, GADM levels, Marine Regions (EEZ, IHO, LME), WGSRPD and
centroids. Spark handles only the parallelism, retries and Iceberg I/O; the sidecar does the geocoding.

It follows the same pattern as [spark-taxonomy](../spark-taxonomy), which uses a matching-ws sidecar.

```
<source table> (v_decimallatitude, v_decimallongitude, v_country)
  → trim, blank → null, drop rows without both coordinates
  → distinct (latitude, longitude, country)
  → parse coordinates as doubles; drop those that don't parse or are out of range
  → key: SHA-256 of the verbatim values (geocodeKey)
  → left-anti-join keys already geocoded with this --geocoder-version   (incremental reruns)
  → repartition(--partitions)
  → per row: GET http://localhost:8080/geocode/reverse?lat=...&lng=...   (the executor's sidecar)
  → append to Iceberg table (Parquet), partitioned by geocoderVersion
```

The output has one row per distinct verbatim (latitude, longitude, country), not one row per occurrence. To join
it back to the source, use the verbatim columns, or compute the same `geocodeKey` there.

`v_country` is not sent to the service, because geocode-ws only reads `lat`, `lng`, `uncertainty*` and `layer`.
It is kept in the key and the output so that the stated country can be compared with `countryCode` /
`countryCodes`. That comparison needs the verbatim country parsed first (e.g. "uk" → GB), and this job does not
do it.

## Build

```bash
mvn package
```

## Run

The job runs on Kubernetes as a Stackable `SparkApplication`: `manifest.yaml` for test and `manifest-prod.yaml`
for production. `run.sh` and `run-prod.sh` build the jar, copy it to HDFS and (re)apply the manifest:

```bash
./run.sh        # test
./run-prod.sh   # production
```

Job arguments go in the manifest's `args` list. For a trial run, add for example `--limit 100000`.

### Database credentials (one-time, per namespace)

geocode-ws connects to PostGIS at start-up, to load the centroids layer. The manifests contain no database host,
user or password. The sidecar reads `GEOCODE_DB_URL`, `GEOCODE_DB_USERNAME` and `GEOCODE_DB_PASSWORD` from a
Secret named `geocode-ws-db`. Create it by hand in each namespace, and never commit it:

```bash
kubectl --context test -n test create secret generic geocode-ws-db \
  --from-literal=GEOCODE_DB_URL='jdbc:postgresql://<host>/<db>?ApplicationName=geocode-ws' \
  --from-literal=GEOCODE_DB_USERNAME='<user>' \
  --from-literal=GEOCODE_DB_PASSWORD='<password>'

# and likewise with --context production -n production, using the production database
```

To keep the values out of your shell history, use `--from-env-file` with a file you then delete.

### The geocode sidecar

The executor's `podOverrides` add a `geocode-ws` container to every executor pod, so each executor has its own
geocoder at `localhost:8080`, with no shared service to scale or overload. Locally the equivalent is:

```bash
sudo docker volume create --driver local \
  --opt type=nfs \
  --opt o=addr=storage.gbif.org,ro,nfsvers=4.1,nolock,soft \
  --opt device=:/mnt/large/maps/geocode/layers \
  geocode-layers

sudo docker run -d --name geocode-ws -p 8080:8080 -p 8081:8081 --memory 20g \
  -v geocode-layers:/data/layers:ro \
  -e GEOCODE_DB_URL=... -e GEOCODE_DB_USERNAME=... -e GEOCODE_DB_PASSWORD=... \
  docker.gbif.org/gbif/geocode-ws:2.0.7-x

curl 'http://localhost:8080/geocode/reverse?lat=50&lng=0'
```

- **Registry:** the cluster pulls the image through the mirror, `docker-mirror.gbif.org/gbif/geocode-ws:<tag>`
  (the same image and tag as on `docker.gbif.org`).
- **Shapefiles:** they come from an `nfs` volume (`storage.gbif.org:/mnt/large/maps/geocode/layers`), mounted
  read-only at `/data/layers`. Every node that can run an executor must be able to mount it. The files must be
  readable by the pod's user. If the mount is missing, the container's entrypoint exits after 60 s and names
  the missing files.
- **User and `/app/tmp`:** the image is built for UID 10001, but Stackable runs the whole pod as UID 1000. That
  user cannot write the image's `/app/tmp` (`java.io.tmpdir`, where Tomcat creates its work directory), so the
  manifests mount an `emptyDir` there. Without it the sidecar exits at once with `Unable to create tempDir`.
- **Pin the tag:** the manifests use `2.0.7-x` and `--geocoder-version geocode-2.0.7-x`. When you change the
  image or the shapefiles, change both. Reruns with the same label only geocode coordinates that are not done
  yet. A new label geocodes everything again, into a new partition.
- **Start-up:** loading the shapefiles takes a few minutes. The first task on each executor waits (up to
  `--service-timeout-minutes`, default 20) until a real lookup at (0, 0) succeeds.
- **Database:** with the default layers, PostGIS is used only at start-up. The `PG_*` layers query it on every
  request, so do not use them here. The connection pool is reduced to 1 per sidecar.
- **Sizing:** the sidecar gets 12Gi, and the JVM takes 80% of that (9.6 GB heap). The live heap of 2.0.7-x after
  GC is ~4.5 GiB; in production at 12Gi the JVM used up to 9.7 GiB, ~2.3 GiB below the limit.
  The Spark container's own limit is `spark.executor.memory` + `spark.executor.memoryOverhead` (test: 8G + 4g, prod: 16G + 10g).
  The default 25% overhead was OOMKilled while shuffling for the distinct, so the overhead is set explicitly.
  CPU is split by what each lookup costs on each side, measured with cgroup `cpu.stat`: ~0.39 ms in Spark (Apache
  HttpClient 5, Jackson parsing bytes, building the row, Parquet) and ~0.53 ms in geocode-ws (measured with a
  2.0.8 build; 2.0.7-x was ~20% slower per lookup on test, and the same speed in production). Hence
  test: Spark 5 + sidecar 7, prod: 13 + 19. On test that gave ~13,000 lookups/s per pod, with both containers near
  their limits. Re-measure if either side changes: if one container is throttled and the other is not, move cores.
  `spark.executor.cores` is the number of concurrent lookups.
- **Failures:** connection errors and 5xx/429 responses are retried (`--request-retries`). If they persist, the
  task fails, so nothing partial is committed. Executor pods are not restarted, so if a sidecar dies, its
  executor's tasks fail and Spark retries them elsewhere (`spark.task.maxFailures=4`). A 4xx, or a 5xx that
  persists, for one coordinate is stored in the `error` column, and the job carries on.

## Output table

| column | notes |
|---|---|
| geocodeKey | SHA-256 of the verbatim values (`sha2(to_json(struct(v_decimallatitude, v_decimallongitude, v_country)), 256)`) |
| v_decimallatitude, v_decimallongitude, v_country | the trimmed verbatim values |
| decimalLatitude, decimalLongitude | the coordinates sent (verbatim cast to double) |
| countryCode | ISO 3166-1 alpha-2 code of the closest `Political` / `EEZ` / `MR_EEZ` / `PoliticalEEZ` location |
| countryCodes | all of those codes, closest first, distinct: the candidate countries GBIF pipelines compares the stated country against |
| political, continent, gadm0 … gadm3, eez, iho, lme, wgsrpd, centroid | title of the closest location of that type (distance 0 means inside it) |
| politicalId … centroidId | its id (e.g. Marine Regions MRGID, GADM GID) |
| centroidDistance | distance to the closest centroid, in degrees (only centroids within the lookup's uncertainty are returned) |
| locations | the full response: `array<struct<id, type, source, title, isoCountryCode2Digit, distance, distanceMeters>>` |
| error | why a lookup failed; null otherwise |
| geocoderVersion, runTs | provenance |

geocode-ws 2.x names the Marine Regions types `MR_EEZ`, `MR_IHO` and `MR_LME`. Older versions, including the
one behind `api.gbif.org/v1/geocode`, name them `EEZ`, `IHO` and `LME`. The flat columns accept both names.

## Arguments

| arg | default |
|---|---|
| `--source-table` | required |
| `--target-table` | required; created if missing |
| `--geocoder-version` | required; a label for the geocoder and its layers, used for incremental reruns |
| `--column-prefix` | `v_`: the source columns are `v_decimallatitude`, `v_decimallongitude` and `v_country` (matched case-insensitively). The coordinate columns are required; a missing country column is stored as null |
| `--layers` | the service's defaults; otherwise a comma-separated list, e.g. `Political,Continent,GADM,MR` |
| `--service-url` | `http://localhost:8080` |
| `--service-timeout-minutes` | 20 |
| `--request-retries` | 5 |
| `--partitions` | 200. The manifests use more (test 2,000, production 3,000): about ten tasks per slot, so the last round of tasks, while cores sit idle, is short |
| `--limit` | none |
