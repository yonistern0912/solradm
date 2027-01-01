# Reindex a flat Solr collection

Use `solradm coll migrate` with `transform: identity` to rebuild a flat SolrCloud collection under a new name. You can change shard counts, move between clusters or rebuild after changing analyzers. Each live input document produces one output document. The destination generates new versions. No DataImportHandler or vector fields are required.

To turn numbered vectors into children instead, choose `transform: flat_to_nested` and follow the [nested vector runbook](./migration.md). That remains the default for existing migration YAML. Both modes require direct filesystem access to immutable source indexes. The separate `solradm coll reindex` command uses an import handler.

## 1. Choose the releases and write path

| Source | Destination | Available paths |
| --- | --- | --- |
| 9.x | 9.x | Direct, offline build, installation from 9.3 onward |
| 9.x | 10.x | Direct, offline build and installation |
| 10.x | 10.x | Direct, offline build and installation |
| 10.x | 9.x | Rejected during planning and compilation |

The two sides can run different minor and patch releases. Compile a worker for the exact pair. `version: auto` discovers each side at planning time using `/solr/admin/info/system`. You can require a minor with `version: "9.10"` or an exact release with `version: "9.10.0"`. Quote version numbers in YAML. Discovery checks active nodes hosting the collection. Finish rolling upgrades first. The plan records exact releases, and each worker checks its loaded Solr library. Discovery does not download or switch worker binaries.

- **Direct** uses `strategy: direct` and `install: false`. It streams batches into a fresh writable collection, commits and verifies the live data. Start here for a first reindex.
- **Staging** uses `strategy: build` and `install: false`. It builds and checks offline indexes. It leaves the target untouched.
- **Installation** uses `strategy: build` and `install: true`. It builds, verifies and installs indexes into a fresh **read-only** destination. Set `location` to the path where every target node sees the same work directory. Configure the appropriate backup repository and Solr filesystem permissions. Solr 9.0–9.2 lack `INSTALLSHARDDATA`.

A worker uses separate JVMs, one with the source release's Lucene and one with the target release's Solr and Lucene. Only the destination JVM builds segments. Test the actual release pair, configsets, codecs and update processors on a pilot before production.

## 2. Install the CLI and local worker

Run these commands from the repository root on Linux. Install [uv](https://docs.astral.sh/uv/), Python 3.13 and JDK 21. Keep the repository checkout for the Java worker scripts. Download and verify the matching [Apache Solr distributions](https://archive.apache.org/dist/solr/solr/) and unpack them. Each home must contain `server/solr-webapp/webapp/WEB-INF/lib/solr-core-*.jar`. The same path works for both variables when the versions match.

```bash
uv sync --locked
source .venv/bin/activate
solradm coll migrate --help
export SOLR_SOURCE_HOME=/opt/solr-9.9.0-slim
export SOLR_TARGET_HOME=/opt/solr-9.9.0-slim
java -version
javac -version
migration/compile
TRANSFORM=identity PLAIN=1 migration/test/smoke
```

On first use, complete the solradm configuration wizard and rerun the help command. The smoke test uses disposable embedded cores, performs a partitioned reindex into two ranges and checks the output. Omit `PLAIN=1` to test identity with stored vectors. For a 9.10.0 to 10.1.0 migration, change both home variables to the matching distributions. Keep them exported for all local worker commands. Recompile after changing releases. Use separate checkouts for concurrent runs with different release pairs.

For OpenShift, use [the PVC and Job setup](./migration.md#openshift-and-powerflex) and edit `migration/openshift.yaml`. Set `transform: identity`, select a strategy, and configure the image and mounts. The following example builds a worker for two different minors. Push the image to your registry before scheduling Jobs.

```bash
docker build --build-arg SOURCE=solr:9.9.0-slim \
  --build-arg TARGET=solr:9.10.0-slim \
  -t registry.example.org/search/reindex:9.9.0-to-9.10.0 migration
```

Use full images where slim releases are unavailable or plugins require them. Include any external codecs and plugins on the corresponding classpath. The coordinator needs network access to both clusters and their advertised core URLs. For Basic authentication, supply `SOLR_SOURCE_USER`, `SOLR_SOURCE_PASSWORD`, `SOLR_TARGET_USER` and `SOLR_TARGET_PASSWORD` through your secret manager. Configure trusted CAs for requests and the JVMs. Keep credentials out of the YAML and URLs.

## 3. Prepare a target and the two configsets

This local example uses a writable destination named `products_v2` on the same Solr 9.9.0 cluster as `products`. Substitute your actual hosts, shard count and names. The curl examples assume an unauthenticated local cluster. Use your normal authenticated requests on secured clusters.

1. Back up the source, its configset and routing information. Confirm you can restore them. Reserve enough disk for the source snapshot, target, transaction logs, merges, scratch files and any staged copies.
2. Export the exact source configset. Prepare and upload a compatible target configset named `products_v2_conf` using your normal deployment process. Use the same string unique key, compatible field types and cardinalities, a numeric `_version_` with DocValues, a working update log and a deterministic update chain. Disable automatic field creation and repeated enrichment. Both collections must use the same `compositeId` routing configuration, including any `router.field`.
3. Create a dedicated empty destination with one NRT replica per shard. The example uses the default router and two shards. Prevent application writes until validation finishes.

```bash
SOLR=http://localhost:8983/solr
curl -fsS -X POST "$SOLR/admin/collections?action=CREATE&name=products_v2&numShards=2&replicationFactor=1&collection.configName=products_v2_conf"
```

4. Copy the deployed configsets, including schema, solrconfig.xml, dictionaries and other dependencies, to the worker's work directory. The worker copies each into its own disposable Solr home. Ensure the worker can read both directories and write under the work directory.

```bash
mkdir -p /srv/reindex/{source,target}/conf
cp -a /path/to/products/conf/. /srv/reindex/source/conf/
cp -a /path/to/products_v2/conf/. /srv/reindex/target/conf/
cp migration/reindex.yaml ./products-reindex.yaml
```

Edit `products-reindex.yaml`. Set `work` to the directory above and `index` to the absolute path template on the read-only snapshot mount, for example `/mnt/source/{core}/data/index`. Check `index.properties` and actual core directories. For different per-shard layouts, use a corrected inventory in step 4. Review `replicas` before starting. The example requests a single NRT replica. Omit the setting to use the source's maximum counts per replica type.

**Check field recovery before freezing writes.** Stored values retain their order and duplicates. DocValues can recover supported numeric, date, sorted and sorted-set fields, with the ordering and deduplication of the stored column. Use `projection: "*,hidden_field"` to include DocValues excluded from `fl=*` for remote verification. For vector identity reindexing use stored FLOAT32 vectors on the live destination. Only mark reproducible generated fields as `derived`. Copy-field destinations are regenerated. Indexed text alone cannot recover original input. Obtain missing data from an authoritative source. Existing nested blocks, custom per-request routing and non-reproducible source fields are outside this workflow.

## 4. Freeze writes and capture the plan

Drain producers and wait for outstanding updates. Hard-commit the source, make it read-only, and wait for the reload and all leaders to settle. Keep queries available if your deployment allows it.

```bash
curl -fsS -X POST "$SOLR/products/update" -H 'Content-Type: application/json' \
  -d '{"commit":{"waitSearcher":true}}'
curl -fsS -X POST "$SOLR/admin/collections?action=MODIFYCOLLECTION&collection=products&readOnly=true"
solradm coll migrate plan products-reindex.yaml state/products
```

Inspect `state/products/inventory.json`. Verify versions, counts, ranges, commit files and paths. Mount immutable snapshots of those exact commits read-only at the planned paths. For a local test, copy each entire committed index from a stopped source or a point-in-time snapshot. A read-only mount of files that Solr can still merge or delete is insufficient. The destination must remain reachable during a live run.

If paths need correction, copy the inventory, edit only the relevant volume or path entries, and plan into a **new** state directory with `--inventory corrected.json`. Use that directory for subsequent commands. Recapture the plan after a schema, version, transform or source commit change. Plans from before version discovery must be regenerated.

## 5. Run and verify

Keep the state directory on durable storage supporting file locks. The coordinator runs in the foreground. Use another terminal with the same environment to check progress.

```bash
solradm coll migrate start state/products
solradm coll migrate status state/products --details
solradm coll migrate validate state/products --rescan
```

Wait for `start` to finish before validation. Require `status: complete`, matching `expected` and `parents`, and an empty failure map. In identity mode the `vectors` counter counts generated children and stays zero. Vector values still participate in the document checksums. The rescan checks the published directories for staging or rereads the live target through shard-local cursors. Check representative searches, filters, multi-valued fields, retrieved vectors, updates and replica health.

For an optional read-only throughput test after mounting the snapshot, run `solradm coll migrate benchmark products-reindex.yaml state/read-test scan --shards shard1 --inventory state/products/inventory.json`. A direct benchmark writes to its target. Use a separate pilot destination for it.

## 6. Recover or cut over

- `solradm coll migrate pause state/products` drains active work. Use `solradm coll migrate resume state/products` for paused, failed or interrupted runs after resolving the cause. Inspect worker logs under `state/products/logs` or use the Job names in `status --details`. For a version mismatch, rebuild for the recorded pair. For a changed cluster version, capture a new plan against a fresh target.
- `solradm coll migrate abort state/products` is terminal. It preserves the journal and existing output. Check submitted Solr admin requests before cleanup.
- Keep the write fence in place through verification. For installation, make the target writable only after validation. Warm queries and change the application endpoint or existing collection alias. Resume producers on the new destination. Keep the old collection and backups for rollback. Before returning traffic to the old collection, reconcile all writes and deletes made after cutover and restore its write settings. The CLI leaves these operational decisions to the operator.
