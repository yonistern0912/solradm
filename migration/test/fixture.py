"""Create a small committed 9.10 index and two real configsets using the release distributions."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

root = Path(__file__).resolve().parents[1]
work = Path(sys.argv[1]).resolve()
work.mkdir(parents=True, exist_ok=True)
for side, home in [("source", "SOLR9"), ("target", "SOLR10")]:
    conf = work / side / "conf"
    shutil.copytree(Path(os.environ[home]) / "server/solr/configsets/_default/conf", conf)
    schema = conf / "managed-schema.xml"
    fields = """
    <field name="dv_i" type="pint" stored="false" docValues="true" indexed="false" multiValued="false"/>
    <fieldType name="dense" class="solr.DenseVectorField" vectorDimension="768" similarityFunction="cosine"/>
    """
    if side == "source":
        fields += '<dynamicField name="vector_*" type="dense" indexed="true" stored="true" multiValued="false"/>'
    else:
        fields += """
        <field name="embedding" type="dense" indexed="true" stored="true" multiValued="false"/>
        <field name="vector_slot" type="pint" indexed="true" stored="true" multiValued="false"/>
        """
    schema.write_text(schema.read_text().replace("</schema>", fields + "</schema>"))

server = Path(os.environ["SOLR9"]) / "server"
cp = f"{root}/build/reader:{server}/solr-webapp/webapp/WEB-INF/lib/*:{server}/lib/ext/*:{server}/lib/*"
subprocess.run(["javac", "-proc:none", "-cp", cp, "-d", str(work), str(root / "test/Fixture.java")], check=True)
args = dict(work=str(work), action="build", key="id", prefix="vector_", dimensions=768, slots=50, derived=[],
            similarity="cosine", readers=2, writers=2, inflight=4, batch_bytes=8388608, batch_parents=3,
            count=11, part=0, parts=1, destinations={"shard1": {}}, output="out",
            layout={"router": {"name": "compositeId"}, "shards": {
                "shard1": {"range": "80000000-7fffffff", "state": "active", "replicas": {}}}},
            result=str(work / "result.json"))
file = work / "task.json"
file.write_text(json.dumps(args))
scratch = work / "fixture"
scratch.mkdir()
subprocess.run(["java", "-Xmx512m", "-cp", f"{work}:{cp}", "Fixture", str(file)], cwd=scratch, check=True)
index = scratch / "source/fixture/data/index"
args.update(index=str(index), segments=next(index.glob("segments_*")).name)
file.write_text(json.dumps(args))
args.update(action="assemble", inputs=["out/shard1"], output="final")
(work / "assemble.json").write_text(json.dumps(args))
