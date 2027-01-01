"""Exercise a disposable nested target created by the documented live fixture."""
import json
import sys

import requests

base = sys.argv[1].rstrip("/")
if not base.startswith("http://localhost:") or not base.endswith("/solr/migration_fixture"):
    raise SystemExit("Use a disposable localhost collection named migration_fixture")


def query(q, **params):
    response = requests.post(base + "/select", data=dict(q=q, **params), timeout=60)
    response.raise_for_status()
    return response.json()["response"]


def update(data, **params):
    response = requests.post(base + "/update", json=data, params=dict(commit="true", **params), timeout=60)
    response.raise_for_status()


def root():
    return query("id:2", fl="*,[child limit=-1]")["docs"][0]


def equal(a, b):
    return len(a) == len(b) and all(abs(x-y) < 1e-6 for x, y in zip(a, b))


vector = [(x + 3) / 1024 for x in range(768)]
parents = query("{!parent which=$roots score=max v=$kids}", roots="{!field f=_nest_path_ v='/'}",
                kids="{!knn f=embedding topK=4 childrenOf=$roots}" + json.dumps(vector), fl="id,score", rows=4)
assert len({d["id"] for d in parents["docs"]}) == 4
assert parents["docs"][0]["id"] == "2"
assert equal(root()["vectors"][0]["embedding"], vector)
update([{"id": "2", "title_s": {"set": "changed"}}])
assert root()["title_s"] == "changed" and len(root()["vectors"]) == 2
update([{"id": "2#vector#4", "_root_": "2", "embedding": {"set": vector}}], _route_="2")
assert len(root()["vectors"]) == 2 and equal(root()["vectors"][1]["embedding"], vector)
update([{"id": "2", "title_s": "replacement"}])
assert query("_root_:2")["numFound"] == 1
update({"delete": {"id": "3"}})
assert query("_root_:3")["numFound"] == 0
print("Nested retrieval, updates, parent replacement and deletion passed")
