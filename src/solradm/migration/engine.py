"""A durable, single-coordinator job graph. Workers never write the journal."""
from __future__ import annotations

import json
import sqlite3
import threading
import time
import uuid
from collections import Counter
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from pathlib import Path

from .plan import Inventory, Spec, aggregate, fingerprint, partition
from .solr import AdminFailure, Solr, _base, _leader, check_target, replicate, verify_counts
from .workers import Local, OpenShift


def make_plan(directory: Path, spec: Spec, inv: Inventory, action: str, selected=None):
    live = action == "direct" or (action == "build" and spec.install)
    if live and not inv.target_schema:
        raise ValueError("Live writes require a discovered target schema")
    if selected and spec.install and action == "build":
        raise ValueError("A subset benchmark cannot install incomplete shards")
    jobs = partition(spec, inv, action, selected)
    if live:
        for key, job in list(jobs.items()):
            if key.startswith("check-"):
                name = job["targets"][0]
                jobs[f"publish-{name}"] = dict(action="publish", inputs=[key], targets=[name],
                                                status="pending", attempts=0)
    metadata = dict(run=uuid.uuid4().hex[:16], action=action, spec=spec.model_dump(), inventory=inv.model_dump(),
                    live=live, expected=sum(s.count for k, s in inv.sources.items() if not selected or k in selected))
    directory.mkdir(parents=True, exist_ok=False)
    with sqlite3.connect(directory / "manifest.db") as db:
        db.execute("create table run (plan text, digest text, status text, started real, stopped real)")
        db.execute("insert into run values (?, ?, 'planned', null, null)", (json.dumps(metadata), fingerprint(metadata)))
        db.execute("create table jobs (name text primary key, data text)")
        db.executemany("insert into jobs values (?,?)", [(k, json.dumps(v)) for k, v in jobs.items()])
    (directory / "inventory.json").write_text(inv.model_dump_json(indent=2))
    return metadata, jobs


def control(directory, command):
    if not (directory / "manifest.db").is_file():
        raise ValueError("No migration manifest")
    with sqlite3.connect(directory / "manifest.db") as db:
        current = db.execute("select status from run").fetchone()[0]
        if current not in ("running", "pausing", "paused", "failed", "planned"):
            raise ValueError(f"Cannot {command} a {current} migration")
        state = ("aborting" if command == "abort" else "pausing") if current in ("running", "pausing") else (
            "aborted" if command == "abort" else "paused")
        db.execute("update run set status=? where status=?", (state, current))


class Run:
    def __init__(self, directory):
        self.directory = Path(directory).resolve()
        if not (self.directory / "manifest.db").is_file():
            raise ValueError("No migration manifest")
        self.db = sqlite3.connect(self.directory / "manifest.db")
        raw, digest = self.db.execute("select plan, digest from run").fetchone()
        self.plan = json.loads(raw)
        if digest != fingerprint(self.plan):
            raise ValueError("Migration inputs have changed")
        self.spec = Spec.model_validate(self.plan["spec"])
        self.inv = Inventory.model_validate(self.plan["inventory"])
        self.jobs = {k: json.loads(v) for k, v in self.db.execute("select name,data from jobs order by rowid")}
        self.abort = threading.Event()
        self.target = None

    @property
    def status(self):
        return self.db.execute("select status from run").fetchone()[0]

    def summary(self):
        status, start, stop = self.db.execute("select status, started, stopped from run").fetchone()
        done = [j["result"] for j in self.jobs.values() if "source" in j and j["status"] == "done"]
        duration = (stop or time.time()) - start if start else 0
        parents = sum(r["parents"] for r in done)
        vectors = sum(r["vectors"] for r in done)
        return dict(run=self.plan["run"], status=status, action=self.plan["action"],
                    source_version=self.inv.source_version, target_version=self.inv.target_version,
                    transform=self.spec.transform, jobs=dict(Counter(j["status"] for j in self.jobs.values())),
                    expected=self.plan["expected"], parents=parents, vectors=vectors,
                    histogram=[sum(bins) for bins in zip(*(r["histogram"] for r in done))],
                    seconds=round(duration, 2), parents_per_second=round(parents / duration, 2) if duration else 0,
                    vectors_per_second=round(vectors / duration, 2) if duration else 0,
                    failures={k: j["error"] for k, j in self.jobs.items() if j["status"] == "failed"})

    def metrics(self):
        summary = self.summary()
        output = [f'solradm_migration_{key} {summary[key]}\n' for key in
                  ("seconds", "expected", "parents", "vectors", "parents_per_second", "vectors_per_second")]
        output.extend(f'solradm_migration_jobs{{state="{k}"}} {v}\n' for k, v in summary["jobs"].items())
        path = self.directory / "migration.prom"
        tmp = path.with_suffix(".tmp")
        tmp.write_text("".join(output))
        tmp.replace(path)

    def save(self, key):
        with self.db:
            self.db.execute("update jobs set data=? where name=?", (json.dumps(self.jobs[key]), key))

    def _task(self, job):
        spec = self.spec
        task = spec.model_dump(include={"work", "transform", "prefix", "slots", "parts", "dimensions", "derived", "projection",
                                       "readers", "writers", "batch_bytes", "batch_parents", "inflight"})
        task.update(action=job["action"], key=self.inv.key, similarity=self.inv.similarity,
                    sourceVersion=self.inv.source_version, targetVersion=self.inv.target_version,
                    layout=self.inv.layout(job["targets"]), output=job["output"],
                    destinations={k: self.inv.destinations[k].model_dump() for k in job["targets"]})
        if "source" in job:
            source = self.inv.sources[job["source"]]
            task.update(part=job["part"], pvc=source.pvc, index=source.index, count=source.count,
                        segments=source.segments)
            if source.commit_hash:
                task["commitHash"] = source.commit_hash
        if job["action"] == "assemble":
            expected = self.expected(job)
            if expected["parents"] + expected["vectors"] > 2_147_483_519:
                raise ValueError("Target shard exceeds Lucene MAX_DOCS, increase shard count")
            task["inputs"] = [self.jobs[k]["output"] + "/" + job["targets"][0] for k in job["inputs"]]
        return task

    def expected(self, check):
        name = check["targets"][0]
        return aggregate(self.jobs[k]["result"]["outputs"][name] for k in check["inputs"])

    def _check(self, job, result):
        for config in ("sourceConfig", "targetConfig"):
            if config in result and any(other["result"][config] != result[config] for other in self.jobs.values()
                                        if other["status"] == "done" and config in other["result"]):
                raise ValueError(f"Inconsistent configsets across jobs: {config}")
        if "source" in job:
            counts = result["histogram"]
            if len(counts) != self.spec.slots + 1 or sum(counts) != result["parents"] or sum(
                    i * n for i, n in enumerate(counts)) != result["vectors"]:
                raise ValueError("Invalid vector histogram")
            if job["action"] != "scan":
                outputs = result["outputs"]
                if set(outputs) != set(job["targets"]) or any(
                        sum(v[field] for v in outputs.values()) != result[field] for field in ("parents", "vectors")):
                    raise ValueError("Invalid partition totals")
            siblings = [v["result"] for v in self.jobs.values()
                        if v is not job and v.get("source") == job["source"] and v["status"] == "done"]
            if any(s["commitHash"] != result["commitHash"] for s in siblings):
                raise ValueError("Partitions used different source commits")
            if len(siblings) + 1 == self.spec.parts:
                ordered = sorted([*siblings, result], key=lambda v: (v["start"], v["end"]))
                if (ordered[0]["start"] != 0 or any(a["end"] != b["start"] for a, b in zip(ordered, ordered[1:]))
                        or sum(s["parents"] for s in ordered) != self.inv.sources[job["source"]].count):
                    raise ValueError("Missing, overlapping or incomplete source intervals")
        elif job["action"] in ("assemble", "verify"):
            name = job["targets"][0]
            if result["outputs"] != {name: self.expected(job)}:
                raise ValueError(f"Parent, vector or checksum mismatch on {name}")

    def _publish(self, job):
        target, spec = self.target, self.spec
        name = job["targets"][0]
        check = self.jobs[job["inputs"][0]]
        expected = self.expected(check)
        if spec.install:
            inputs = check["inputs"]
            path = (self.jobs[inputs[0]] if len(inputs) == 1 else check)["output"] + "/" + name
            target.async_admin(job["token"], "INSTALLSHARDDATA", spec.timeout, shard=name,
                               repository=spec.repository, location=spec.location.rstrip("/") + "/" + path)
        verify_counts(target, _leader(target.collection()["shards"][name]), expected, spec.transform)
        desired = spec.replicas or self.inv.replicas
        replicate(target, name, desired, job["token"], spec.timeout)
        return {"replicas": desired}

    def _rescan(self):
        """Read the final published directories, or the live target, without touching the source."""
        workers = OpenShift(self.spec) if self.spec.kube else Local(self.spec, self.directory)
        def inspect(job):
            token = "mig-" + self.plan["run"] + "-" + uuid.uuid4().hex[:14]
            dest = job["targets"][0]
            task = self._task(job)
            if self.plan["live"]:
                task["action"] = "verify"
                task.pop("inputs", None)
            elif len(task["inputs"]) != 1:
                task["inputs"] = [job["output"] + "/" + dest]
            result = workers.run(token, task, self.abort)
            self._check(job, result)
        with ThreadPoolExecutor(max_workers=self.spec.parallelism) as pool:
            list(pool.map(inspect, (j for j in self.jobs.values() if j["action"] in ("assemble", "verify"))))

    def validate(self, rescan=False):
        if any(j["status"] != "done" for j in self.jobs.values()):
            raise ValueError("Unfinished or failed jobs")
        for job in self.jobs.values():
            self._check(job, job["result"])
        if self.summary()["parents"] != self.plan["expected"]:
            raise ValueError("Unexpected total parent count")
        if self.plan["live"]:
            target = self.target or Solr(self.spec.target, "target")
            state = check_target(self.spec, self.inv, target)
            for name, shard in state["shards"].items():
                leader = _leader(shard)
                self.inv.destinations[name].base = _base(leader)
                self.inv.destinations[name].core = leader["core"]

            def verify(item):
                name, shard = item
                check = self.jobs.get(f"check-{name}")
                if not check:
                    return
                expected = self.expected(check)
                replicas = list(shard["replicas"].values())
                if Counter(r["type"] for r in replicas) != Counter(self.spec.replicas or self.inv.replicas):
                    raise ValueError(f"Replica topology mismatch for {name}")
                _leader(shard)
                for replica in replicas:
                    if replica["state"] != "active":
                        raise ValueError(f"Replica not active: {replica['core']}")
                    verify_counts(target, replica, expected, self.spec.transform)
            with ThreadPoolExecutor(max_workers=self.spec.parallelism) as pool:
                list(pool.map(verify, state["shards"].items()))
        if rescan:
            if self.plan["action"] not in ("direct", "build"):
                raise ValueError("Extraction-only benchmarks have no index to rescan")
            self._rescan()

    def _launch(self, key, pool, workers):
        job = self.jobs[key]
        if job["status"] != "running":
            token = "mig-" + self.plan["run"] + "-" + uuid.uuid4().hex[:14]
            job.update(status="running", token=token, attempts=job["attempts"] + 1,
                       output=f"runs/{self.plan['run']}/{token}", started=time.time())
            self.save(key)
        if job["action"] == "publish":
            return pool.submit(self._publish, job)
        return pool.submit(workers.run, job["token"], self._task(job), self.abort)

    def _schedule(self, workers):
        futures = {}
        spec = self.spec
        direct_committed = False
        # Finish ready downstream stages early. Avoid a cluster-wide barrier for offline jobs.
        priority = sorted(self.jobs, key=lambda k: (self.jobs[k]["status"] != "running",
                          {"publish": 0, "assemble": 1, "verify": 1}.get(self.jobs[k]["action"], 2)))
        with ThreadPoolExecutor(max_workers=spec.parallelism) as pool:
            while True:
                state = self.status
                if state == "aborting":
                    self.abort.set()
                if state == "running":
                    if (self.plan["action"] == "direct" and not direct_committed and
                            all(j["status"] == "done" for j in self.jobs.values() if "source" in j)):
                        self.target.call(self.target.name + "/update", post=True, body={"commit": {"waitSearcher": True}})
                        direct_committed = True
                    for key in priority:
                        job = self.jobs[key]
                        if len(futures) >= spec.parallelism:
                            break
                        if job["status"] not in ("pending", "running") or key in futures.values():
                            continue
                        if job["action"] == "verify" and not direct_committed:
                            continue
                        if all(self.jobs[k]["status"] == "done" for k in job.get("inputs", [])):
                            futures[self._launch(key, pool, workers)] = key
                if not futures:
                    return
                done, _ = wait(futures, timeout=1, return_when=FIRST_COMPLETED)
                for future in done:
                    key = futures.pop(future)
                    job = self.jobs[key]
                    try:
                        result = future.result()
                        self._check(job, result)
                        job.update(status="done", result=result)
                        job.pop("error", None)
                    except Exception as exc:
                        retry = job["attempts"] <= spec.retries and job["action"] != "publish"
                        job.update(status="pending" if retry else "failed", error=str(exc),
                                   terminal_admin_failure=isinstance(exc, AdminFailure))
                    job["seconds"] = time.time() - job["started"]
                    self.save(key)
                    print(f"{key} {job['status']} {job.get('error', '')}", flush=True)
                if done:
                    self.metrics()

    def execute(self, resume=False):
        import fcntl
        with (self.directory / "coordinator.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            state = self.status
            if (not resume and state != "planned") or (resume and state not in ("failed", "paused", "running", "pausing")):
                raise ValueError(f"Unexpected migration state {state}")
            if self.plan["live"]:
                self.target = Solr(self.spec.target, "target")
                current = check_target(self.spec, self.inv, self.target,
                                       fresh=not any(j["attempts"] for j in self.jobs.values()))
                for name, shard in current["shards"].items():
                    leader = _leader(shard)
                    self.inv.destinations[name].base = _base(leader)
                    self.inv.destinations[name].core = leader["core"]
            workers = OpenShift(self.spec) if self.spec.kube else Local(self.spec, self.directory)
            for key, job in self.jobs.items():
                if job["status"] == "failed" and job["action"] == "publish" and not job.get("terminal_admin_failure"):
                    # Unknown outcome (e.g. connection loss). Reconcile the existing async ID.
                    job["status"] = "running"
                    self.save(key)
                if job["status"] == "failed" or (job["status"] == "running" and not self.spec.kube
                                                 and job["action"] != "publish"):
                    job["status"] = "pending"
                    self.save(key)
            with self.db:
                self.db.execute("update run set status='running', started=coalesce(started,?), stopped=null", (time.time(),))
            final = "failed"
            try:
                self._schedule(workers)
                if self.status in ("pausing", "aborting"):
                    final = "paused" if self.status == "pausing" else "aborted"
                else:
                    self.validate()
                    final = "complete"
            finally:
                with self.db:
                    self.db.execute("update run set status=?, stopped=?", (final, time.time()))
                self.metrics()
