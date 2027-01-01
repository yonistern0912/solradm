# Migrating flat vectors to nested documents

For a flat reindex without changing document structure, follow the [reindex guide](./reindex.md). It also explains how to select releases, install the CLI and build a matching worker. This page covers `transform: flat_to_nested`, the default for existing migration configurations.

Run `solradm coll migrate` from a Linux coordinator with durable local storage. It launches isolated Java workers locally or as OpenShift Jobs. The coordinator never receives document payloads. It saves a SQLite journal, an inventory export, failure details and Prometheus textfile metrics under the state directory.

The reader opens a committed index with the source release's Lucene. A bounded pipe carries length-framed JavaBin records into a JVM running the target release. The workers use primitive float arrays when both releases support them and lists for older versions. The writer creates one child in `vectors` per populated `vector_N`. It keeps the root key, sets the child key to `<root>#vector#<N>`, stores the numeric `vector_slot`, and indexes and stores `embedding`. A missing slot stays missing. A root without vectors remains searchable.

## Prepare the target and the worker

1. Back up the source collection, configset and routing information. Verify a restore on a disposable cluster. Keep the original collection available for rollback.
2. For the 9.10 to 10.1 example, create an independent Solr 10.1 cluster with Java 21 and a new collection with one NRT leader per shard. Keep application writes away from it. Start with the same 464 ranges. Different shard counts are supported for the same `compositeId` router and routing field. Custom per-request routing that cannot be reproduced from the root is unsupported.
3. Port the configset to Solr 10. Merge the definitions inside `migration/nested-fields.xml` into the target schema. Retain existing business fields and analyzers. Use a string unique key, a matching indexed `_root_` with DocValues, `_nest_path_` and a numeric `_version_` with DocValues. For a 9.x destination, keep the 9.x parameter names and adapt the example schema to that release. Remove obsolete vector slot definitions. Reserve `vectors`, `vector_slot`, `embedding` and the child ID delimiter. Leave `vectors` as a pseudo-field. Disable automatic field creation with `update.autoCreateFields=false`. Do not require parent-only fields on children.
4. Match the source similarity and FLOAT32 encoding. Translate `hnswMaxConnections` to `hnswM` and `hnswBeamWidth` to `hnswEfConstruction`. Preserve the source values initially. Use a fixed update chain that accepts full nested documents, generates versions, runs the nested processor and avoids repeated enrichment. Enable the update log. Test atomic updates before release.
5. Supply trusted, unmodified copies of the two runtime configsets under `<work>/source/conf` and `<work>/target/conf`. The embedded cores start with private copies on scratch storage. Include synonyms, dictionaries and all referenced files. The supplied images use the slim distributions. Pin compatible full distributions or add your codecs and plugins to the respective worker classpaths if required. Test configsets with cluster-only plugins in the embedded runtime before scheduling a full build.
6. Build the worker from the repository root and make the image available in the worker namespace.

```bash
docker build -t registry.example.org/search/solradm-migration:1 migration
```

Use the exact deployed patch versions when rebuilding, for example with `--build-arg SOURCE=solr:9.10.0-slim`. The coordinator uses the project's normal Python environment. For local workers set absolute `SOLR_SOURCE_HOME` and `SOLR_TARGET_HOME` paths pointing at unpacked distributions and put JDK 21 on PATH. Run `migration/compile`. The embedded smoke test `migration/test/smoke` compiles both workers and exercises a real source fixture with deletions, gaps, a 50-vector record, partitioned reads and two output ranges.

## OpenShift and PowerFlex

Copy `migration/openshift.yaml` and adjust its URLs, context, volume names, image and resource limits. Its initial settings create verified files only. The Solr URLs end in `/solr`. Without a URL, discovery can use the named solradm ZooKeeper context. The coordinator needs HTTP access to the advertised core addresses on both clusters during planning. Use separate `SOLR_SOURCE_USER`, `SOLR_SOURCE_PASSWORD`, `SOLR_TARGET_USER` and `SOLR_TARGET_PASSWORD` environment variables for Basic authentication. Configure trusted CAs for Python and both Java runtimes. Never put credentials in URLs or manifests.

- Use a worker namespace that can mount both the input claims and a shared read-write work PVC. Set `kube.context` or `source.context` to a solradm context with a kubecontext and namespace. Grant Job and ConfigMap creation and inspection, Job deletion, and Pod and log reads to the coordinator. Worker pods do not mount service account tokens. Mount target credentials through `kube.secret` using the two target environment variable names for direct ingestion and remote verification.
- Map the source leader with `pvc` and `index` templates. Variables are `{pod}` (first hostname component), `{node}`, `{core}` and `{shard}`. The index path is relative to the PVC root. Check actual data directories including any `index.properties` overrides. A PVC can contain many cores. Mounting it on multiple nodes may be impossible in ReadWriteOnce mode. Use restored CSI snapshot claims or serialize access where needed. Check CSI snapshot classes, restore performance, quota, attachment limits and PVC retention before scaling any source workloads down.
- With writes drained, hard-commit the source, set its collection `readOnly=true`, wait for reload and stable commits, then run `plan` while all leaders are reachable. Take snapshots of those exact commits or stop the source pods and wait for detach. Workers mount claims read-only. No worker opens the original data as a writable Solr core. When reads stay online during a pilot, use immutable clones.
- Check the generated `inventory.json`. If needed, edit a copy of the inventory and use `plan ... --inventory corrected.json` with a fresh state directory. Preserve router, schema fingerprints, counts and commit identifiers. The inventory can pin each source's SHA-256 `commit_hash` of its segments file. If a source commit changes, recapture the plan. Never silently substitute a different generation.
- Use node-local NVMe for `emptyDir` or set `kube.storage_class` for a generic ephemeral PVC. Size scratch for every target range a worker intersects, uncommitted updates, merges and assembly. Provision shared space for all completed subindexes and any assembled copies. Retrying creates a fresh output path. Keep a cleanup budget for abandoned attempts.
- For installation, mount the same shared data at `location` on every target node, grant the Solr process filesystem and security-policy access, and configure the backup repository if using a named one. Omitting `repository` uses Solr's default. The writer requires a filesystem mount. A bare object-store URL cannot receive its files.

To run locally, omit `kube`, use absolute paths for `work` and each input index, and set `worker` to the path of `migration/worker`. Local jobs use the same journal and checks. Keep source files on a read-only mount.

## Pilot and throughput

Choose a median shard, a large shard and a shard with many vectors. Use independent state directories. The last command below writes to an empty, writable, isolated pilot collection specified by `direct-pilot.yaml`.

```bash
solradm coll migrate benchmark pilot.yaml state/scan scan --shards shard1,shard12,shard37
solradm coll migrate benchmark pilot.yaml state/transform transform --shards shard1,shard12,shard37
solradm coll migrate benchmark pilot.yaml state/build build --shards shard1,shard12,shard37
solradm coll migrate benchmark direct-pilot.yaml state/direct direct --shards shard1,shard12,shard37
solradm coll migrate status state/build --details
```

`scan` decodes live fields and vectors and reports the slot-count histogram. `transform` adds the binary pipe, conversion, routing and hashing. `build` writes and verifies offline indexes, with installation disabled for subset benchmarks. `direct` uses persistent SolrJ clients and bounded concurrent JavaBin updates to shard leaders. It commits once all readers finish and checks all roots and children through shard-local cursors. Set `projection` to include DocValues fields hidden by `fl=*`. Test the entire install and replication workflow against a dedicated full-range pilot before projecting downtime.

For a 464 × 12.5 million parent collection, an eight-hour build needs about 201,389 parents/s before allowing for installation and validation. A 768-dimensional FLOAT32 vector consumes 3,072 raw bytes, plus stored copies and graph data. Measure the live mean vectors per root. Use observed output sizes and steady-state rates under sustained merges. Compare **elapsed time through validation and replica recovery**. Small fixtures measure JVM startup and correctness only.

Start with two reader threads, four writers, four in-flight batches, 8 MiB and 1,000 roots per batch. A single larger tree travels intact. The byte bound uses the source binary frame size. For direct loads, disable soft auto-commits on the target, use five-minute hard commits with `openSearcher=false`, and keep transaction logs bounded. The worker sets those JVM properties for configsets using the standard placeholders. Restore production settings after loading. Avoid force merges.

Compare 8, 16 and 32 CPUs and 256, 512 and 1,024 MiB indexing buffers in appropriately sized pilots. Vary `parallelism` from 8 to 32, 64, 128, 232 and 464 while monitoring PowerFlex latency, bandwidth, throttling, JVM GC, merge backlog and replica recovery. Use `parts > 1` to split large shards into disjoint document intervals if the underlying claims permit parallel attachment. Each reader scans its interval once. SolrJ checks the target hash route for every root. Subindexes from multiple inputs are combined with Lucene's directory overload of `addIndexes`.

## Production run

Select `strategy: build` with `install: true` and a read-only empty target for offline installation. Select `strategy: direct` with `install: false` and a writable empty target for direct ingestion. A build with `install: false` leaves staged files only. Use a fresh target and journal for each run. A live run adds replicas after verification using `replicas` or the maximum source count per replica type. Check available nodes and placement rules.

```bash
solradm coll migrate plan production.yaml state/production
solradm coll migrate start state/production
solradm coll migrate status state/production --details
solradm coll migrate validate state/production --rescan
```

Run the foreground coordinator in a durable session. The SQLite journal must remain on a filesystem supporting file locks. The coordinator writes `migration.prom` for a Prometheus textfile collector. Durations include pauses. Worker IDs identify OpenShift Jobs, immutable ConfigMaps, and local logs. For a single input the install path is the reader's `output/<destination>`. For multiple inputs it is the assembly job's `output/<destination>`. All are relative to the work directory.

```bash
solradm coll migrate pause state/production
solradm coll migrate resume state/production
solradm coll migrate abort state/production
```

Pause drains active workers. Resume a paused, failed or interrupted coordinator from the same directory. Completed partitions are retained. Local retries create fresh directories and direct retries replace whole roots. OpenShift resumes existing Job IDs. A terminal abort cancels tracked workers, preserves evidence and leaves already submitted Solr administration work to settle. Inspect outstanding requests before cleaning up. Do not delete a PVC or clear the target as a recovery step.

## Validate and cut over

Each run checks parent and vector totals, source commit identity, configset consistency and a per-shard order-independent sum of SHA-256 digests over canonical root data. Offline checks include unique IDs, live block boundaries, slots, nested paths, versions and stored versus indexed vector values. `validate` rechecks the journal and live replica counts. `--rescan` also rereads the published directories or live target to recompute the digests. Do this before allowing any application writes.

Original stored values take precedence over DocValues. Sorted-set DocValues cannot recover duplicates or insertion order. Restore sensitive fields from authoritative data if needed. The reader rejects unsupported populated columns. List only reproducible generated fields in `derived`. Audit all copy destinations, since the reader assumes they are purely derived. Changing the router, field semantics or input data requires a new plan.

Use a root filter for normal searches. The parent-level search below requires Solr 10.1 query features. Check the query support on earlier destinations before choosing them. For 10.1, use these parameters, substituting a real 768-value query vector.

```text
q={!parent which=$roots score=max v=$kids}
roots={!field f=_nest_path_ v='/'}
kids={!knn f=embedding topK=20 childrenOf=$roots}[...]
rows=20
fl=id,score
```

Set `rows` as well as `topK` to bound the merged result. Use `parents.preFilter` for parent restrictions. Test recall against exact best-child scores and enforce production latency and recall budgets. Verify zero-vector roots, holes, 50 populated slots, retrieval, updates and deletions. For child changes send `_root_` and route by the original root key or routing field. Delete entire trees by root ID.

Only after all checks pass, restore the target's production commit policy, enable writes where needed, warm searches and switch application configuration to the new cluster. Keep the write fence until durable replay or dual-write support is ready. A cross-cluster switch requires an application or proxy change. Retain Solr 9 for rollback. Replay post-cutover updates and deletes into the reverse mapping before returning traffic. New data must remain representable in the old slot schema during that window. The CLI deliberately leaves workload shutdown, snapshots, application routing and business write capture to the deployment operator.

After acceptance, remove only the completed run's scratch artifacts, Jobs and ConfigMaps. Confirm the run ID in `status` and the artifact list in `status --details`. Retain the journal and validation report.

References include [Solr nested documents](https://solr.apache.org/guide/solr/10_1/indexing-guide/indexing-nested-documents.html), [nested search](https://solr.apache.org/guide/solr/10_1/query-guide/searching-nested-documents.html) and [shard installation](https://solr.apache.org/guide/solr/10_1/deployment-guide/shard-management.html).

## Reproduce the live acceptance check

Use disposable localhost SolrCloud instances with JDK 21. From an activated solradm environment run `migration/compile` and `python migration/test/fixture.py /absolute/path/to/new/work`. Create a one-shard Solr 9 collection named `migration_source_fixture` using the generated `source/conf` and a Solr 10 collection named `migration_fixture` using `target/conf`. Disable schemaless indexing, use one NRT per shard and keep these collections separate from any real workloads.

1. Run `python migration/test/seed.py http://localhost:18994/solr/migration_source_fixture`. Use the actual localhost port. Make the source read-only and capture the committed index.
2. Point a local spec at those collections and the generated work directory. Run the direct strategy against two destination shards or the install strategy against one read-only destination shard. Run validation and confirm 15 parents and 28 vectors.
3. Enable writes on the fixture target. Run `python migration/test/acceptance.py http://localhost:18993/solr/migration_fixture`. This test modifies and deletes fixture documents. Recreate a clean target for the next run.
