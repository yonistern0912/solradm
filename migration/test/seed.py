"""Seed a disposable, empty, single-shard Solr 9.10 source for live acceptance checks."""
import sys

import requests

base = sys.argv[1].rstrip("/")
if not base.startswith("http://localhost:") or not base.endswith("/solr/migration_source_fixture"):
    raise SystemExit("Use a disposable localhost collection named migration_source_fixture")
response = requests.get(base + "/select", params={"q": "*:*", "rows": 0}, timeout=30)
response.raise_for_status()
if response.json()["response"]["numFound"] != 0:
    raise SystemExit("The fixture source must be empty")

docs = []
for i in range(15):
    doc = {"id": str(i), "title_s": f"doc {i}", "dv_i": i+15, "flags_ss": ["a", "z", "a"]}
    if i:
        for n in (0, 4):
            doc[f"vector_{n}"] = [(x+1+i+n)/1024 for x in range(768)]
    docs.append(doc)
response = requests.post(base + "/update", params={"commit": "true"}, json=docs, timeout=60)
response.raise_for_status()
print("Committed 15 parents, 28 vectors")
