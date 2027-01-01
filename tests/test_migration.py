import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from typer.testing import CliRunner

from solradm.migration import engine
from solradm.migration.plan import Inventory, Spec, aggregate, bounds, partition
from solradm.migration.workers import resources

ALL = "80000000-7fffffff"
LOW = "80000000-ffffffff"
HIGH = "0-7fffffff"


def spec(**options):
    return Spec(source={"collection": "source"}, target={"collection": "target"},
                work="/work", **options)


def inventory(source=(LOW, HIGH), target=(ALL,)):
    return Inventory(
        source_version="9.10.0", target_version="10.1.0", key="id", similarity="cosine", router={"name": "compositeId"},
        sources={f"shard{i}": dict(range=r, count=10, segments="segments_a", index=f"/index/{i}")
                 for i, r in enumerate(source)},
        destinations={f"dest{i}": dict(range=r) for i, r in enumerate(target)})


def test_range_intersections_are_signed_and_order_independent():
    assert bounds(ALL) == (-(1 << 31), (1 << 31) - 1)
    layout = inventory((HIGH, LOW), (LOW, HIGH))
    jobs = partition(spec(), layout, "build")
    assert jobs["read-shard0-0"]["targets"] == ["dest1"]
    assert set(layout.layout(jobs["read-shard0-0"]["targets"])["shards"]) == {"dest1"}
    jobs = partition(spec(parts=3), inventory((ALL,), (HIGH, LOW)), "build")
    assert len(jobs["check-dest0"]["inputs"]) == 3
    assert jobs["read-shard0-1"]["targets"] == ["dest0", "dest1"]
    assert len(partition(spec(), inventory(), "build")["check-dest0"]["inputs"]) == 2


@pytest.mark.parametrize("ranges", [(HIGH,), (LOW, LOW), (ALL, HIGH), ("bad",)])
def test_reject_invalid_coverage(ranges):
    with pytest.raises(ValueError):
        inventory(target=ranges)


def test_openshift_isolates_source_mount():
    s = spec(kube=dict(image="worker", work_pvc="stage", context="oc", secret="auth"))
    cfg, job = resources(s, "test", dict(pvc="data", action="build", index="core/data/index"))
    pod = job["spec"]["template"]["spec"]
    mounts = {v["name"]: v for v in pod["containers"][0]["volumeMounts"]}
    assert mounts["source"]["readOnly"]
    assert not mounts["work"]["readOnly"]
    assert pod["automountServiceAccountToken"] is False
    assert "envFrom" not in pod["containers"][0]
    assert json.loads(cfg["data"]["job.json"])["index"] == "/source/core/data/index"
    with pytest.raises(ValueError, match="PVC"):
        partition(s, inventory(), "build")


def test_checksum_combines_modulo_each_lane():
    a = dict(parents=1, vectors=2, checksum="f" * 64)
    b = dict(parents=2, vectors=5, checksum="0000000000000001" * 4)
    assert aggregate([a, b]) == dict(parents=3, vectors=7, checksum="0" * 64)


def test_resume_only_retries_failed_partition_and_validates_combined_output(tmp_path, monkeypatch):
    path = tmp_path / "state"
    engine.make_plan(path, spec(retries=0, parallelism=1), inventory(), "build")
    calls = []
    row = dict(parents=10, vectors=20, checksum="1" * 64)

    def worker(name, task, abort):
        if task["action"] == "assemble":
            return {"outputs": {"dest0": aggregate([row, row])}}
        calls.append(task["index"])
        if len(calls) == 2:
            raise IOError("simulated failure")
        return dict(parents=10, vectors=20, histogram=[0, 0, 10] + [0]*48, commitHash="a"*64,
                    start=0, end=10, outputs={"dest0": row})

    monkeypatch.setattr(engine, "Local", lambda *a: SimpleNamespace(run=worker))
    with pytest.raises(ValueError, match="Unfinished"):
        engine.Run(path).execute()
    assert engine.Run(path).status == "failed"
    run = engine.Run(path)
    run.execute(resume=True)
    assert run.status == "complete"
    assert run.summary()["parents"] == 20 and calls == ["/index/0", "/index/1", "/index/1"]
    assert "solradm_migration_vectors 40" in (path / "migration.prom").read_text()
    run.jobs["check-dest0"]["result"]["outputs"]["dest0"]["checksum"] = "0" * 64
    with pytest.raises(ValueError, match="checksum"):
        run.validate()


def test_cli_local_plan_is_read_only_and_abort_is_terminal(tmp_path):
    from solradm.commands.collections.migrate import migration
    runner = CliRunner()
    conf = tmp_path / "spec.json"
    inv = tmp_path / "inventory.json"
    conf.write_text(spec().model_dump_json())
    inv.write_text(inventory().model_dump_json())
    path = str(tmp_path / "state")
    result = runner.invoke(migration, ["plan", str(conf), path, "--inventory", str(inv)])
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["expected"] == 20
    assert runner.invoke(migration, ["pause", path]).exit_code == 0
    assert engine.Run(path).status == "paused"
    assert runner.invoke(migration, ["abort", path]).exit_code == 0
    assert runner.invoke(migration, ["resume", path]).exit_code != 0
    assert engine.Run(path).status == "aborted"


def test_no_partial_install_or_live_unverified_inventory(tmp_path):
    inv = inventory()
    with pytest.raises(ValueError, match="discovered"):
        engine.make_plan(tmp_path / "state", spec(strategy="direct"), inv, "direct")
    inv.target_schema = "verified"
    with pytest.raises(ValueError, match="incomplete"):
        engine.make_plan(tmp_path / "state", spec(install=True, location="/repo"), inv, "build", {"shard1"})


def test_preflight_blocks_schema_guessing_and_nonempty_destination():
    from solradm.migration.solr import Solr, check_target
    from solradm.migration.plan import fingerprint

    cfg = spec(strategy="direct")
    target = Solr(cfg.target.model_copy(update={"url": "http://localhost:18993/solr"}), "target")
    inv = inventory()
    inv.target_schema = fingerprint({})
    target.collection = lambda: {"router": inv.router, "shards": {"dest0": dict(
        range=ALL, state="active", replicas={"n1": dict(leader="true", state="active", type="NRT")})}}
    target.schema = lambda: {}
    target.version = lambda state: "10.1.0"
    chain = {"processor": "add-schema-fields", "default": "true"}
    target.call = lambda endpoint, **kw: ({"config": {"updateRequestProcessorChain": [chain]}}
                                          if "config" in endpoint else {"response": {"numFound": 1}})
    with pytest.raises(ValueError, match="autoCreateFields"):
        check_target(cfg, inv, target, fresh=True)
    chain["default"] = "false"
    with pytest.raises(ValueError, match="nonempty"):
        check_target(cfg, inv, target, fresh=True)


def test_resume_reconciles_already_completed_install(monkeypatch):
    from solradm.migration.solr import Solr

    target = Solr(spec().target.model_copy(update={"url": "http://localhost:18993/solr"}), "target")
    calls = []

    def call(path, **params):
        calls.append(params["action"])
        return {"status": {"state": "completed"}}

    monkeypatch.setattr(target, "call", call)
    target.async_admin("job", "INSTALLSHARDDATA", 3600)
    assert calls == ["REQUESTSTATUS"]


def test_rescan_reopens_assembled_path_and_rejects_changed_config(tmp_path, monkeypatch):
    cfg = spec()
    path = tmp_path / "state"
    engine.make_plan(path, cfg, inventory(), "build")
    run = engine.Run(path)
    for key, job in run.jobs.items():
        job.update(status="done", output=key)
        job["result"] = {"targetConfig": "original", "outputs": {"dest0": {
            "parents": 10, "vectors": 10, "checksum": "1" * 64}}}

    def rescan(name, task, abort):
        assert task["inputs"] == ["check-dest0/dest0"]
        return {"targetConfig": "changed"}

    monkeypatch.setattr(engine, "Local", lambda *a: SimpleNamespace(run=rescan))
    with pytest.raises(ValueError, match="Inconsistent configsets"):
        run._rescan()


def test_openshift_spec_example_and_secret(tmp_path):
    from solradm.migration.plan import Spec
    import yaml

    example = Path(__file__).resolve().parents[1] / "migration/openshift.yaml"
    settings = Spec.model_validate(yaml.safe_load(example.read_text()))
    settings.kube.secret = "target-basic"
    settings.kube.storage_class = "nvme"
    cfg, job = resources(settings, "job", {"action": "verify"})
    pod = job["spec"]["template"]["spec"]
    assert "target-basic" not in str(cfg)
    assert pod["containers"][0]["envFrom"] == [{"secretRef": {"name": "target-basic"}}]
    assert any("ephemeral" in v for v in pod["volumes"])
    assert all(v["name"] != "source" for v in pod["volumes"])


@pytest.mark.parametrize(("source", "target"), [
    ("9.0.0", "9.2.1"), ("9.6.1", "9.10.0"), ("9.9.0", "10.0.0"),
    ("10.0.0", "10.1.0"), ("10.1.0", "10.1.0"),
])
def test_reindex_pins_worker_pair_on_every_task(tmp_path, source, target):
    cfg = spec(transform="identity")
    cfg.source.version = source.rsplit(".", 1)[0]
    cfg.target.version = target
    inv = inventory()
    inv.source_version, inv.target_version, inv.transform = source, target, "identity"
    inv.similarity = None
    engine.make_plan(tmp_path / "run", cfg, inv, "build")
    run = engine.Run(tmp_path / "run")
    assert run.summary()["source_version"] == source
    assert run.summary()["target_version"] == target
    assert run.summary()["transform"] == "identity"
    task = run._task(dict(run.jobs["read-shard0-0"], output="out"))
    assert task["transform"] == "identity"
    assert task["sourceVersion"] == source and task["targetVersion"] == target
    assert task["similarity"] is None


def test_version_detection_checks_each_node_and_rejects_mixed_versions():
    from solradm.migration.solr import Solr

    target = Solr(spec().target.model_copy(update={"url": "http://localhost:18993/solr"}), "target")
    nodes = {"http://a/solr": "10.0.0", "http://b/solr": "10.0.0"}
    calls = []
    state = {"shards": {str(i): {"replicas": {"replica": {"state": "active", "base_url": base}}}
                        for i, base in enumerate([*nodes, *nodes])}}

    def info(path, base):
        assert path == "admin/info/system"
        calls.append(base)
        return {"lucene": {"solr-spec-version": nodes[base]}}

    target.call = info
    assert target.version(state) == "10.0.0"
    assert sorted(calls) == sorted(nodes)
    nodes["http://a/solr"] = "10.1.0"
    with pytest.raises(ValueError, match="single target"):
        target.version(state)
    nodes["http://a/solr"] = "8.11.2"
    with pytest.raises(ValueError, match="release"):
        target.version(state)


def test_reject_mismatched_versions_transforms_and_unsupported_install():
    inv = inventory()
    with pytest.raises(ValueError, match="transform changed"):
        partition(spec(transform="identity"), inv, "build")
    cfg = spec()
    cfg.source.version = "9.1"
    with pytest.raises(ValueError, match="does not match"):
        partition(cfg, inv, "build")
    inv.source_version, inv.target_version = "10.0.0", "9.10.0"
    with pytest.raises(ValueError, match="downgrades"):
        partition(spec(), inv, "direct")
    inv.source_version, inv.target_version = "9.1.0", "9.2.1"
    assert partition(spec(strategy="direct"), inv, "direct")
    with pytest.raises(ValueError, match="INSTALLSHARDDATA"):
        partition(spec(install=True, location="/repo"), inv, "build")
    inv.target_version = "9.3.0"
    assert partition(spec(install=True, location="/repo"), inv, "build")


def test_identity_handles_plain_and_reserved_fields_without_nested_schema():
    from solradm.migration.solr import _schema_check, verify_counts

    fields = [dict(name=name, type="string", stored=True, multiValued=False)
              for name in ("id", "vectors", "vector_999", "embedding", "vector_slot")]
    fields.append(dict(name="_version_", type="long", docValues=True))
    schema = dict(uniqueKey="id", fields=fields, fieldTypes=[])
    assert _schema_check(spec(transform="identity"), schema, schema) == ("id", None)
    with pytest.raises(ValueError, match="Missing target field"):
        _schema_check(spec(), schema, schema)
    target = SimpleNamespace(count=lambda replica, q: {"*:*": 4}[q])
    verify_counts(target, {"core": "test"}, {"parents": 4, "vectors": 0}, "identity")
    with pytest.raises(ValueError, match="Count mismatch"):
        verify_counts(target, {"core": "test"}, {"parents": 3, "vectors": 0}, "identity")


def test_target_upgrade_blocks_live_resume():
    from solradm.migration.solr import check_target

    target = SimpleNamespace(collection=lambda: {}, version=lambda state: "10.1.1")
    with pytest.raises(ValueError, match="version changed"):
        check_target(spec(), inventory(), target)


def test_local_reindex_example_and_version_constraints():
    import yaml

    example = Path(__file__).resolve().parents[1] / "migration/reindex.yaml"
    data = yaml.safe_load(example.read_text())
    settings = Spec.model_validate(data)
    assert settings.source.version == settings.target.version == "auto"
    assert settings.strategy == "direct" and settings.transform == "identity"
    for bad in (9.10, "9", "8.11.2", "10.0.0-SNAPSHOT", "11.0.0"):
        data["target"]["version"] = bad
        with pytest.raises(ValueError):
            Spec.model_validate(data)
