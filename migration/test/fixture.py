"""Create a small committed Solr index and two real configsets using the release distributions."""
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys

root = Path(__file__).resolve().parents[1]
work = Path(sys.argv[1]).resolve()
work.mkdir(parents=True, exist_ok=True)
homes = {"source": os.environ.get("SOLR_SOURCE_HOME") or os.environ["SOLR9"],
         "target": os.environ.get("SOLR_TARGET_HOME") or os.environ["SOLR10"]}
transform = os.environ.get("TRANSFORM", "flat_to_nested")
plain = os.environ.get("PLAIN") == "1"
if plain and transform != "identity":
    raise ValueError("PLAIN=1 requires TRANSFORM=identity")
for side, home in homes.items():
    conf = work / side / "conf"
    shutil.copytree(Path(home) / "server/solr/configsets/_default/conf", conf)
    schema = conf / "managed-schema.xml"
    fields = """
    <field name="dv_i" type="pint" stored="false" docValues="true" indexed="false" multiValued="false"/>
    """
    if plain:
        fields += """
        <field name="vectors" type="string" stored="true" multiValued="false"/>
        <field name="vector_0" type="string" stored="true" multiValued="false"/>
        """
    else:
        fields += """
        <fieldType name="dense" class="solr.DenseVectorField" vectorDimension="768" similarityFunction="cosine"/>
        """
        if side == "source" or transform == "identity":
            fields += '<dynamicField name="vector_*" type="dense" indexed="true" stored="true" multiValued="false"/>'
        else:
            fields += """
            <field name="embedding" type="dense" indexed="true" stored="true" multiValued="false"/>
            <field name="vector_slot" type="pint" indexed="true" stored="true" multiValued="false"/>
            """
    xml = schema.read_text()
    if transform == "identity":
        xml = re.sub(r'<field name="_(?:root|nest_path)_"[^>]+/>', "", xml)
    elif side == "target":
        xml = re.sub(r'<field name="_root_"[^>]+/>',
                     '<field name="_root_" type="string" indexed="true" stored="false" docValues="true"/>', xml)
        xml = xml.replace('name="_nest_path_" type="_nest_path_"', 'name="_nest_path_" type="_nest_path_" docValues="true"')
    schema.write_text(xml.replace("</schema>", fields + "</schema>"))

server = Path(homes["source"]) / "server"
cp = f"{root}/build/reader:{server}/solr-webapp/webapp/WEB-INF/lib/*:{server}/lib/ext/*:{server}/lib/*"
subprocess.run(["javac", "-proc:none", "-cp", cp, "-d", str(work), str(root / "test/Fixture.java")], check=True)
args = dict(sourceVersion=(root / "build/reader/release").read_text().strip(),
            targetVersion=(root / "build/writer/release").read_text().strip(),
            transform=transform, plain=plain, work=str(work), action="build", key="id", prefix="vector_", dimensions=768, slots=50, derived=[],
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
