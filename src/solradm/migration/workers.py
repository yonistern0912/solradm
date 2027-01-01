"""One immutable task per process or Job. No document data crosses the coordinator."""
from __future__ import annotations

import json
import os
import signal
import subprocess
import time
from pathlib import Path

from .plan import Spec


def environment(spec):
    return {"READER_HEAP": spec.reader_heap, "WRITER_HEAP": spec.writer_heap}


class Local:
    def __init__(self, spec, directory):
        self.spec = spec
        self.logs = directory / "logs"
        self.logs.mkdir(exist_ok=True)

    def run(self, name, task, abort):
        args = self.logs / f"{name}.json"
        result = self.logs / f"{name}.result"
        args.write_text(json.dumps(dict(task, result=str(result))))
        log = self.logs / f"{name}.log"
        with log.open("wb") as out:
            proc = subprocess.Popen([self.spec.worker, task["action"], str(args)], stdout=out,
                                    stderr=out, start_new_session=True, env=os.environ | environment(self.spec))
            deadline = time.monotonic() + self.spec.timeout
            try:
                while proc.poll() is None:
                    if abort.wait(0.5) or time.monotonic() > deadline:
                        raise RuntimeError(f"Stopped or timed out, see {log}")
                if proc.returncode:
                    raise RuntimeError(f"Worker exited with {proc.returncode}, see {log}")
            finally:
                if proc.poll() is None:
                    os.killpg(proc.pid, signal.SIGTERM)
                    try:
                        proc.wait(10)
                    except subprocess.TimeoutExpired:
                        os.killpg(proc.pid, signal.SIGKILL)
                        proc.wait()
        return json.loads(result.read_text())


def resources(spec: Spec, name, task):
    kube = spec.kube
    labels = {"app.kubernetes.io/name": "solradm-migrate", "migration-job": name}
    metadata = {"name": name, "labels": labels}
    mounts, volumes = [], []

    def mount(volume, path, read_only, **definition):
        mounts.append({"name": volume, "mountPath": path, "readOnly": read_only})
        volumes.append({"name": volume, **definition})

    mount("work", spec.work, False, persistentVolumeClaim={"claimName": kube.work_pvc})
    mount("spec", "/task", True, configMap={"name": name})
    if kube.storage_class:
        claim = {"storageClassName": kube.storage_class, "accessModes": ["ReadWriteOnce"],
                 "resources": {"requests": {"storage": kube.scratch}}}
        mount("scratch", "/scratch", False, ephemeral={"volumeClaimTemplate": {"spec": claim}})
    else:
        mount("scratch", "/scratch", False, emptyDir={"sizeLimit": kube.scratch})
    task = dict(task, result="/dev/termination-log")
    if "index" in task:
        mount("source", "/source", True, persistentVolumeClaim={"claimName": task.pop("pvc"), "readOnly": True})
        task["index"] = str(Path("/source") / task["index"])

    config = {"apiVersion": "v1", "kind": "ConfigMap", "metadata": metadata, "immutable": True,
              "data": {"job.json": json.dumps(task)}}
    limits = {"memory": kube.memory, "cpu": str(kube.cpu)}
    if not kube.storage_class:
        limits["ephemeral-storage"] = kube.scratch
    env = environment(spec) | {"TMPDIR": "/scratch"}
    container = {"name": "worker", "image": kube.image, "args": [task["action"], "/task/job.json"],
                 "volumeMounts": mounts, "env": [{"name": k, "value": v} for k, v in env.items()],
                 "resources": {"requests": limits, "limits": limits},
                 "securityContext": {"allowPrivilegeEscalation": False, "runAsNonRoot": True,
                                     "capabilities": {"drop": ["ALL"]}}}
    if kube.secret and task["action"] in ("direct", "verify"):
        container["envFrom"] = [{"secretRef": {"name": kube.secret}}]
    pod = {"restartPolicy": "Never", "automountServiceAccountToken": False,
           "containers": [container], "volumes": volumes}
    job = {"apiVersion": "batch/v1", "kind": "Job", "metadata": metadata,
           "spec": {"backoffLimit": 0, "activeDeadlineSeconds": spec.timeout,
                    "template": {"metadata": {"labels": labels}, "spec": pod}}}
    return config, job


class OpenShift:
    def __init__(self, spec):
        from kubernetes import client
        from solradm.config.util import get_context
        from solradm.kube.utils import get_kube_context_info

        context = get_context(spec.kube.context or spec.source.context)
        if not context:
            raise ValueError("Missing solradm context for worker namespace")
        kube = get_kube_context_info(context)
        self.spec, self.ns = spec, kube.namespace
        self.core = client.CoreV1Api(kube.api_client)
        self.batch = client.BatchV1Api(kube.api_client)

    def run(self, name, task, abort):
        from kubernetes.client.exceptions import ApiException

        config, job = resources(self.spec, name, task)
        try:
            self.core.create_namespaced_config_map(self.ns, config)
        except ApiException as exc:
            if exc.status != 409 or self.core.read_namespaced_config_map(name, self.ns).data != config["data"]:
                raise
        try:
            self.batch.create_namespaced_job(self.ns, job)
        except ApiException as exc:
            if exc.status != 409:
                raise
        while True:
            if abort.is_set():
                self.batch.delete_namespaced_job(name, self.ns, propagation_policy="Foreground")
                raise RuntimeError(f"Aborted Job {name}")
            status = self.batch.read_namespaced_job_status(name, self.ns).status
            if status.failed:
                raise RuntimeError(f"Job {name} failed, inspect oc logs job/{name} -n {self.ns}")
            if status.succeeded:
                pods = self.core.list_namespaced_pod(self.ns, label_selector=f"migration-job={name}").items
                pod = next(p for p in pods if p.status.phase == "Succeeded")
                message = pod.status.container_statuses[0].state.terminated.message
                try:
                    return json.loads(message or "")
                except ValueError:  # Kubernetes truncates termination messages at 4096 bytes.
                    log = self.core.read_namespaced_pod_log(pod.metadata.name, self.ns, tail_lines=20)
                    line = next(s for s in reversed(log.splitlines()) if s.startswith("MIGRATION_RESULT "))
                    return json.loads(line.partition(" ")[2])
            abort.wait(5)
