"""Solr discovery and explicit, resumable installation into a dedicated collection."""
from __future__ import annotations

import os
import re
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urlsplit

import requests

from .plan import Destination, Endpoint, Inventory, SourceShard, Spec, check_versions, fingerprint


class AdminFailure(RuntimeError):
    """Solr confirmed terminal failure. Transport errors leave submission status unknown."""


def _base(replica):
    url = replica["base_url"].rstrip("/")
    Endpoint(collection="replica", url=url)
    return url


def _leader(shard):
    leaders = [r for r in shard["replicas"].values()
               if str(r.get("leader")).lower() == "true" and r["state"] == "active"]
    if len(leaders) != 1 or shard["state"] != "active":
        raise ValueError("An active leader is required for every shard")
    return leaders[0]


class Solr:
    def __init__(self, endpoint: Endpoint, side: str):
        self.endpoint, self.side = endpoint, side
        self.name = endpoint.collection
        self.base = endpoint.url
        if not self.base and endpoint.context:
            from solradm.config.util import get_context
            from solradm.commands.collections.reindex import get_collection_from_zk
            context = get_context(endpoint.context)
            if context is None:
                raise ValueError(f"Unknown context {endpoint.context}")
            coll = get_collection_from_zk(context.zk, self.name)
            self.base = next(r.base_url for s in coll.shards for r in s.replicas if r.state == "active")
        if not self.base:
            raise ValueError(f"Missing {side} Solr URL or context")
        prefix = f"SOLR_{side.upper()}_"
        self.auth = (os.environ[prefix + "USER"], os.environ[prefix + "PASSWORD"]) if prefix + "USER" in os.environ else None

    def call(self, path, *, base=None, post=False, body=None, **params):
        url = (base or self.base).rstrip("/") + "/" + path
        response = requests.request("POST" if post else "GET", url, params=dict(params, wt="json"),
                                    auth=self.auth, json=body, timeout=(10, 300), allow_redirects=False)
        response.raise_for_status()
        data = response.json()
        if params.get("action") == "REQUESTSTATUS" and data.get("status", {}).get("state") == "failed":
            raise AdminFailure(f"Solr task {params['requestid']} failed: {str(data)[:600]}")
        if (data.get("error") or data.get("failure") or data.get("responseHeader", {}).get("status") != 0
                or data.get("responseHeader", {}).get("partialResults")):
            raise RuntimeError(f"Failed or partial Solr response for {path}: {str(data)[:600]}")
        return data

    def collection(self):
        result = self.call("admin/collections", action="CLUSTERSTATUS", collection=self.name)
        return result["cluster"]["collections"][self.name]

    def version(self, state):
        # One request per unique node, even when many shards share a node.
        nodes = {_base(replica) for shard in state["shards"].values()
                 for replica in shard["replicas"].values() if replica["state"] == "active"}

        def release(base):
            info = self.call("admin/info/system", base=base)
            version = info.get("lucene", {}).get("solr-spec-version", "")
            if not re.fullmatch(r"(9|10)\.\d+\.\d+", version):
                raise ValueError(f"Expected a Solr 9.x or 10.x release on {base}, got {version!r}")
            return version

        with ThreadPoolExecutor(max_workers=12) as pool:
            versions = set(pool.map(release, sorted(nodes)))
        if len(versions) != 1:
            raise ValueError(f"Expected a single {self.side} Solr version, found {sorted(versions)}")
        return versions.pop()

    def schema(self):
        schema = self.call(f"{self.name}/schema")["schema"]
        schema["fields"] = self.call(f"{self.name}/schema/fields", showDefaults="true")["fields"]
        return schema

    def check_processors(self):
        config = self.call(f"{self.name}/config/updateRequestProcessorChain")["config"]
        chains = config.get("updateRequestProcessorChain", [])
        if isinstance(chains, dict):
            chains = chains.values()
        for chain in chains:
            if (str(chain.get("default")).lower() == "true" and
                    "add-schema-fields" in str(chain.get("processor", ""))):
                raise ValueError("Set update.autoCreateFields=false before migrating documents")

    def count(self, replica, query):
        result = self.call(replica["core"] + "/select", base=_base(replica), distrib="false", rows=0, q=query)
        if result["response"].get("numFoundExact") is False:
            raise RuntimeError("Inexact Solr count")
        return result["response"]["numFound"]

    def admin(self, action, **params):
        return self.call("admin/collections", post=True, action=action, collection=self.name, **params)

    def async_admin(self, request_id, action, timeout, **params):
        # An interrupted coordinator may already have submitted this exact request.
        deadline = time.monotonic() + timeout
        submitted = False
        while time.monotonic() < deadline:
            response = self.call("admin/collections", action="REQUESTSTATUS", requestid=request_id)
            state = response["status"]["state"]
            if state == "completed":
                return
            if state == "failed":
                raise AdminFailure(f"{action} failed: {str(response)[:600]}")
            if state == "notfound" and not submitted:
                self.admin(action, **params, **{"async": request_id})
                submitted = True
            time.sleep(2)
        raise TimeoutError(f"Check REQUESTSTATUS for {request_id} before retrying")


def _schema_check(spec, source, target):
    key = source["uniqueKey"]
    if key != target["uniqueKey"]:
        raise ValueError("Source and target unique keys differ")
    fields = {f["name"]: f for f in target["fields"]}
    nested = spec.transform == "flat_to_nested"
    types = {t["name"]: t for t in target["fieldTypes"]}
    if key not in fields or not fields.get("_version_", {}).get("docValues"):
        raise ValueError("Missing target unique key or _version_ DocValues")
    if nested:
        for name in ("_root_", "_nest_path_", "_version_", "embedding", "vector_slot", key):
            if name not in fields:
                raise ValueError(f"Missing target field {name}")
        vector = types[fields["embedding"]["type"]]
        if (not fields["embedding"].get("stored") or not fields["embedding"].get("indexed")
                or fields["embedding"].get("multiValued") or not fields["vector_slot"].get("stored")
                or not fields["_root_"].get("indexed") or not fields["_root_"].get("docValues")
                or not fields["_version_"].get("docValues") or not fields["_nest_path_"].get("docValues")
                or fields["_root_"]["type"] != fields[key]["type"]
                or not types[fields["_nest_path_"]["type"]]["class"].endswith("NestPathField")):
            raise ValueError("Check nested fields, stored embeddings, _root_ and _version_ DocValues")
    original_types = {t["name"]: t for t in source["fieldTypes"]}
    reserved = {"embedding", "vectors", "vector_slot"} if nested else set()
    if (reserved | {key}) & set(spec.derived):
        raise ValueError("A migration field is marked as derived")
    for f in source["fields"]:
        name = f["name"]
        if name in ("_version_", "_root_", "_nest_path_", "_nest_parent_") or name in spec.derived:
            continue
        if name in reserved:
            raise ValueError(f"Reserved source field {name}")
        if nested and name.startswith(spec.prefix) and name[len(spec.prefix):].isdigit():
            if not f.get("indexed") or int(name[len(spec.prefix):]) >= spec.slots:
                raise ValueError(f"Check slot count and indexed vectors for {name}")
            continue
        # Unused indexed-only definitions (e.g. _text_) are common. Fields.java
        # checks actual FieldInfos and rejects any unrecoverable populated column.
        if any(c["dest"] == name for c in source.get("copyFields", [])):
            continue
        if not f.get("stored") and not f.get("docValues"):
            continue
        dest = fields.get(name)
        if dest and (f.get("multiValued") != dest.get("multiValued")
                     or (not dest.get("stored") and not dest.get("docValues"))):
            raise ValueError(f"Check target cardinality and retrievability for {name}")
    if not nested:
        return key, None
    matches = [original_types[f["type"]] for f in source["fields"] + source.get("dynamicFields", [])
               if f["name"].startswith(spec.prefix) and
               (f["name"][len(spec.prefix):].isdigit() or f["name"] == spec.prefix + "*")]
    if not matches:
        raise ValueError("No vector fields matched the configured prefix")
    similarity = vector.get("similarityFunction", "euclidean").lower()
    for model in [vector, *matches]:
        if (not model["class"].endswith("DenseVectorField") or int(model["vectorDimension"]) != spec.dimensions
                or model.get("vectorEncoding", "FLOAT32").upper() != "FLOAT32"
                or model.get("similarityFunction", "euclidean").lower() != similarity):
            raise ValueError("Vector type, dimension, encoding or similarity changed")
    return key, similarity


def readonly(collection):
    return str(collection.get("readOnly", False)).lower() == "true"


def check_target(spec, inventory, target, *, fresh=False):
    state = target.collection()
    if target.version(state) != inventory.target_version:
        raise ValueError("Target Solr version changed since planning")
    if (state["router"] != inventory.router or
            {k: s["range"] for k, s in state["shards"].items()} !=
            {k: d.range for k, d in inventory.destinations.items()} or
            fingerprint(target.schema()) != inventory.target_schema):
        raise ValueError("Target layout or schema changed since planning")
    if readonly(state) != spec.install:
        raise ValueError("Installation requires readOnly=true, direct ingestion requires readOnly=false")
    if fresh:
        target.check_processors()
        for shard in state["shards"].values():
            if len(shard["replicas"]) != 1 or _leader(shard)["type"] != "NRT":
                raise ValueError("Initialize the destination with one NRT per shard")
        if target.call(f"{target.name}/select", q="*:*", rows=0)["response"]["numFound"]:
            raise ValueError("Refusing to start on a nonempty destination")
    return state


def discover(spec: Spec):
    source, target = Solr(spec.source, "source"), Solr(spec.target, "target")
    src, dst = source.collection(), target.collection()
    if not readonly(src):
        raise ValueError("Freeze writes and hard-commit the source before capturing the manifest")
    if src["router"] != dst["router"]:
        raise ValueError("Routing semantics must match across clusters")
    source_version, target_version = source.version(src), target.version(dst)
    check_versions(spec, source_version, target_version)
    schemas = source.schema(), target.schema()
    key, similarity = _schema_check(spec, *schemas)
    destinations = {name: Destination(range=shard["range"], base=_base(_leader(shard)), core=_leader(shard)["core"])
                    for name, shard in dst["shards"].items()}

    def identify(item):
        name, shard = item
        replica = _leader(shard)
        core = replica["core"]
        status = source.call("admin/cores", action="STATUS", base=_base(replica), core=core)["status"][core]
        index = status["index"]
        if index["numDocs"] != source.count(replica, "*:*"):
            raise ValueError(f"Source count changed on {name}")
        values = dict(core=core, shard=name, pod=urlsplit(_base(replica)).hostname.split(".")[0],
                      node=replica["node_name"])
        return name, SourceShard(range=shard["range"], count=index["numDocs"], segments=index["segmentsFile"],
                                 weight=index.get("sizeInBytes", 0), index=spec.index.format(**values),
                                 pvc=spec.pvc.format(**values))

    with ThreadPoolExecutor(max_workers=min(spec.parallelism, 32)) as pool:
        sources = dict(pool.map(identify, src["shards"].items()))
    replicas = {kind: max(sum(r["type"] == kind for r in shard["replicas"].values())
                          for shard in src["shards"].values()) for kind in ("NRT", "TLOG", "PULL")}
    inv = Inventory(source_version=source_version, target_version=target_version, transform=spec.transform,
                    key=key, similarity=similarity, router=src["router"], sources=sources,
                    destinations=destinations, source_schema=fingerprint(schemas[0]),
                    target_schema=fingerprint(schemas[1]), replicas=replicas)
    if spec.install or spec.strategy == "direct":
        check_target(spec, inv, target, fresh=True)
    return inv


def verify_counts(target, replica, expected, transform):
    total = target.count(replica, "*:*")
    roots = total if transform == "identity" else target.count(replica, "-_nest_path_:*")
    if roots != expected["parents"] or total - roots != expected["vectors"]:
        raise ValueError(f"Count mismatch on {replica['core']}: roots={roots}, children={total-roots}")


def replicate(target, shard, desired, token, timeout):
    replicas = target.collection()["shards"][shard]["replicas"]
    counts = Counter(r["type"] for r in replicas.values())
    for kind, count in desired.items():
        for i in range(counts[kind], count):
            target.async_admin(f"{token}-{kind}-{i}", "ADDREPLICA", timeout,
                               shard=shard, type=kind, waitForFinalState="true")
