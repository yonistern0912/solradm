"""Immutable migration inputs and hash-range based work partitioning."""
from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path
from typing import Annotated, Literal
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field, PositiveInt, field_validator, model_validator

Name = Annotated[str, Field(pattern=r"^[a-zA-Z0-9_][a-zA-Z0-9_.-]*$")]
Release = Annotated[str, Field(pattern=r"^(?:9|10)\.[0-9]+\.[0-9]+$")]
Transform = Literal["identity", "flat_to_nested"]


class Model(BaseModel):
    model_config = ConfigDict(extra="forbid")


class Endpoint(Model):
    collection: Name
    version: str = Field("auto", pattern=r"^(?:auto|(?:9|10)\.[0-9]+(?:\.[0-9]+)?)$")
    url: str = ""
    context: str | None = None

    @field_validator("url")
    @classmethod
    def safe_url(cls, value):
        parsed = urlsplit(value)
        if value and (parsed.scheme not in ("http", "https") or not parsed.hostname or
                      parsed.username or parsed.password or parsed.query or parsed.fragment):
            raise ValueError("Supply a Solr base URL without credentials")
        return value.rstrip("/")


class OpenShift(Model):
    image: str
    work_pvc: Name
    context: str | None = None
    secret: Name | None = None
    cpu: PositiveInt = 8
    memory: str = "24Gi"
    scratch: str = "300Gi"
    storage_class: str | None = None


class Spec(Model):
    source: Endpoint
    target: Endpoint
    work: str
    index: str = "{core}/data/index"
    pvc: str = "{pod}"
    kube: OpenShift | None = None
    worker: str = "migration/worker"
    transform: Transform = "flat_to_nested"
    strategy: Literal["build", "direct"] = "build"
    install: bool = False
    repository: str | None = None
    location: str = ""
    prefix: str = "vector_"
    slots: PositiveInt = 50
    dimensions: PositiveInt = 768
    derived: list[str] = []
    projection: str = "*"
    parallelism: PositiveInt = 8
    parts: PositiveInt = 1
    readers: PositiveInt = 2
    writers: PositiveInt = 4
    inflight: PositiveInt = 4
    batch_parents: PositiveInt = 1000
    batch_bytes: PositiveInt = 8388608
    retries: int = Field(1, ge=0)
    timeout: PositiveInt = 86400
    reader_heap: str = "2g"
    writer_heap: str = "12g"
    replicas: dict[Literal["NRT", "TLOG", "PULL"], int] | None = None

    @model_validator(mode="after")
    def validate_settings(self):
        if (self.source.collection == self.target.collection and
                (self.source.url or self.source.context) == (self.target.url or self.target.context)):
            raise ValueError("Source and target must be distinct")
        if not Path(self.work).is_absolute() or not self.prefix:
            raise ValueError("An absolute work mount and vector prefix are required")
        if self.install and (self.strategy != "build" or not self.location):
            raise ValueError("Installation requires build strategy and a shared repository location")
        if self.replicas is not None and (min(self.replicas.values(), default=0) < 0 or self.replicas.get("NRT", 0) < 1):
            raise ValueError("Replica counts must be nonnegative with at least one NRT")
        if self.kube and not (self.kube.context or self.source.context):
            raise ValueError("Provide a solradm context for the worker namespace")
        return self


def bounds(value: str) -> tuple[int, int]:
    def signed(number):
        n = int(number, 16)
        return n if n < 2**31 else n - 2**32
    if not re.fullmatch("[0-9a-fA-F]{1,8}-[0-9a-fA-F]{1,8}", value):
        raise ValueError(f"Invalid hash range {value}")
    lo, hi = map(signed, value.split("-"))
    if lo > hi:
        raise ValueError(f"Reversed hash range {value}")
    return lo, hi


class SourceShard(Model):
    range: str
    index: str
    pvc: str = ""
    segments: str = Field(pattern=r"^segments_[a-z0-9]+$")
    count: int = Field(ge=0)
    weight: int = Field(0, ge=0)
    commit_hash: str | None = Field(None, pattern=r"^[0-9a-f]{64}$")


class Destination(Model):
    range: str
    base: str = ""
    core: str = ""


class Inventory(Model):
    key: Name
    source_version: Release
    target_version: Release
    transform: Transform = "flat_to_nested"
    similarity: Literal["cosine", "dot_product", "euclidean", "maximum_inner_product"] | None = None
    router: dict[str, str]
    sources: dict[Name, SourceShard]
    destinations: dict[Name, Destination]
    source_schema: str = ""
    target_schema: str = ""
    replicas: dict[str, int] = {}

    @model_validator(mode="after")
    def coverage(self):
        if self.transform == "flat_to_nested" and not self.similarity:
            raise ValueError("Missing vector similarity in nested migration inventory")
        if self.router.get("name") != "compositeId":
            raise ValueError("Only compositeId with stable routing or router.field is supported")
        for shards in (self.sources, self.destinations):
            expected = -(2**31)
            for lo, hi in sorted(bounds(s.range) for s in shards.values()):
                if lo != expected:
                    raise ValueError("Missing or overlapping shard ranges")
                expected = hi + 1
            if expected != 2**31:
                raise ValueError("Incomplete shard coverage")
        return self

    def layout(self, targets):
        # compositeId hashes independently of shard count. Omitting disjoint ranges
        # avoids a scan of hundreds of slices per root and still rejects misroutes.
        return {"router": self.router, "shards": {
            name: {"range": self.destinations[name].range, "replicas": {}, "state": "active"}
            for name in targets}}


def fingerprint(data):
    return hashlib.sha256(json.dumps(data, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def check_versions(spec: Spec, source: str, target: str):
    for side, version in (("source", source), ("target", target)):
        pin = getattr(spec, side).version
        if pin not in ("auto", version, version.rsplit(".", 1)[0]):
            raise ValueError(f"{side} version {version} does not match {pin}")
    if source.startswith("10.") and target.startswith("9."):
        raise ValueError("Solr 10 to 9 downgrades are unsupported")
    if spec.install and tuple(map(int, target.split(".")[:2])) < (9, 3):
        raise ValueError("INSTALLSHARDDATA requires Solr 9.3 or later. Use strategy: direct")


def partition(spec: Spec, inv: Inventory, action: str, selected: set[str] | None = None) -> dict:
    """Every source document belongs to one interval. The Java router chooses its final slice."""
    if selected is not None and (not selected or selected - inv.sources.keys()):
        raise ValueError("Unknown or empty set of source shards")
    check_versions(spec, inv.source_version, inv.target_version)
    if spec.transform != inv.transform:
        raise ValueError("Inventory transform changed. Capture a new inventory")
    if inv.key in spec.derived or (spec.transform == "flat_to_nested" and
                                   any(f.startswith(spec.prefix) for f in spec.derived)):
        raise ValueError("Cannot discard a unique key or vector field")
    jobs = {}
    for name, shard in sorted(inv.sources.items(), key=lambda pair: -(pair[1].weight or pair[1].count)):
        if selected is not None and name not in selected:
            continue
        p = Path(shard.index)
        if spec.kube and (p.is_absolute() or ".." in p.parts or not shard.pvc or shard.pvc == spec.kube.work_pvc):
            raise ValueError(f"{name} needs a distinct input PVC and relative index path")
        if not spec.kube and not p.is_absolute():
            raise ValueError("Local source index paths must be absolute")
        lo, hi = bounds(shard.range)
        targets = [key for key, dest in inv.destinations.items()
                   if bounds(dest.range)[0] <= hi and bounds(dest.range)[1] >= lo]
        for part in range(spec.parts):
            jobs[f"read-{name}-{part}"] = dict(action=action, source=name, part=part, targets=targets,
                                                status="pending", attempts=0)
    if action in ("build", "direct"):
        for name in inv.destinations:
            inputs = [k for k, v in jobs.items() if "source" in v and name in v["targets"]]
            if inputs:
                jobs[f"check-{name}"] = dict(action="assemble" if action == "build" else "verify",
                                              inputs=inputs, targets=[name], status="pending", attempts=0)
    return jobs


def aggregate(outputs):
    """Combine four independent unsigned lanes of the Java root fingerprint."""
    lanes = [0] * 4
    parents = vectors = 0
    for item in outputs:
        parents += item["parents"]
        vectors += item["vectors"]
        for i in range(4):
            lanes[i] = (lanes[i] + int(item["checksum"][16*i:16*i+16], 16)) % (1 << 64)
    return {"parents": parents, "vectors": vectors, "checksum": "".join(f"{v:016x}" for v in lanes)}
