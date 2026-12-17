import sys, json, time, os, csv
from pathlib import Path
from datetime import datetime, timezone
from confluent_kafka import Producer, Consumer
from confluent_kafka.admin import AdminClient, NewTopic
import pyarrow as pa
from rules import infer
sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"lab6"))
from importlib.util import spec_from_file_location, module_from_spec
spec=spec_from_file_location("lab6_pipeline",Path(__file__).resolve().parents[1]/"lab6"/"pipeline.py")
mod=module_from_spec(spec);spec.loader.exec_module(mod)
connect,NS=mod.connect,mod.NS

OUT = Path(__file__).resolve().parent/"results"
OUT.mkdir(exist_ok=True)
BROKER = "localhost:19092"
FIELDS = ["vacancy_id","grade","work_format","model","answered_at"]
SCHEMA = pa.schema([("vacancy_id",pa.int64())]+[(x,pa.string()) for x in FIELDS[1:]])
def now(): return datetime.now(timezone.utc).isoformat()
def log(**kw): print(json.dumps({"time":now(),**kw},ensure_ascii=False),flush=True)
def write_json(name,obj): (OUT/name).write_text(json.dumps(obj,ensure_ascii=False,indent=2),encoding="utf-8")
def select():
    cat,_=connect()
    rows=cat.load_table(f"{NS}.silver").scan(selected_fields=("vacancy_id","name","description","published_at")).to_arrow().to_pylist()
    def sort_key(r):
        dt=datetime.fromisoformat(r["published_at"].replace("Z","+00:00"))
        if dt.tzinfo is None: dt=dt.replace(tzinfo=timezone.utc)
        return dt.timestamp(),int(r["vacancy_id"])
    rows.sort(key=sort_key,reverse=True)
    seen=set(); batch=[]
    for r in rows:
        if r["description"] in seen: continue
        seen.add(r["description"])
        batch.append(dict(vacancy_id=int(r["vacancy_id"]), name=r["name"] or "",description=r["description"] or ""))
        if len(batch)==150: break
    assert len(batch)==150 and len({r["vacancy_id"] for r in batch})==150
    import hashlib
    audit=[]
    selected_ids={r["vacancy_id"] for r in batch}
    chosen=set()
    for r in rows:
        vid=int(r["vacancy_id"])
        if vid in selected_ids and vid not in chosen:
            audit.append({"vacancy_id":vid,"published_at":r["published_at"],
                          "description_sha256":hashlib.sha256((r["description"] or "").encode()).hexdigest()})
            chosen.add(vid)
    write_json("selection.json",audit)
    write_json("batch.json",batch)
    log(selected=len(batch),source=len(rows))
def producer():
    p=Producer({"bootstrap.servers":BROKER,"enable.idempotence":True})
    for r in json.loads((OUT/"batch.json").read_text(encoding="utf-8")):
        r["sent_at"]=now()
        send(p,"vacancies",r)
        log(sent=r["vacancy_id"])
def send(p,topic,r):
    errors=[]
    p.produce(topic,key=str(r["vacancy_id"]),value=json.dumps(r,ensure_ascii=False).encode(),on_delivery=lambda e,m:errors.append(e) if e else None)
    if p.flush(30) or errors: raise RuntimeError(errors)
def consumer(topic,group):
    c=Consumer({"bootstrap.servers":BROKER,"group.id":group,"enable.auto.commit":False,"auto.offset.reset":"earliest"})
    c.subscribe([topic])
    return c
def decision():
    c=consumer("vacancies","lab7-decision")
    p=Producer({"bootstrap.servers":BROKER,"enable.idempotence":True})
    try:
        while True:
            m=c.poll(1)
            if m is None: continue
            if m.error(): raise RuntimeError(m.error())
            r=json.loads(m.value()); grade,fmt=infer(r["name"],r["description"])
            send(p,"answers",dict(vacancy_id=r["vacancy_id"],grade=grade,work_format=fmt,model="regex-v1",answered_at=now()))
            c.commit(message=m,asynchronous=False)
            log(offset=m.offset(),vacancy_id=r["vacancy_id"],grade=grade,work_format=fmt)
    finally: c.close()
def sink():
    cat,_=connect()
    table=cat.create_table_if_not_exists(f"{NS}.answers",SCHEMA)
    seen=set(table.scan(selected_fields=("vacancy_id",)).to_arrow()["vacancy_id"].to_pylist())
    c=consumer("answers","lab7-sink")
    try:
        while True:
            messages=c.consume(num_messages=25,timeout=5)
            if not messages: continue
            batch=[]
            pending=set()
            for m in messages:
                if m.error(): raise RuntimeError(m.error())
                r=json.loads(m.value())
                if r["vacancy_id"] not in seen and r["vacancy_id"] not in pending:
                    batch.append(r);pending.add(r["vacancy_id"])
            if batch:
                table.append(pa.Table.from_pylist(batch,schema=SCHEMA))
                seen.update(pending)
            c.commit(message=messages[-1],asynchronous=False)
            log(offset=messages[-1].offset(),total=len(seen),batch=len(batch))
    finally: c.close()
def verify():
    cat,_=connect()
    rows=cat.load_table(f"{NS}.answers").scan().to_arrow().to_pylist()
    expected={r["vacancy_id"] for r in json.loads((OUT/"batch.json").read_text(encoding="utf-8"))}
    actual={r["vacancy_id"] for r in rows}
    invalid=[]
    for r in rows:
        try:
            assert set(r)==set(FIELDS) and isinstance(r["vacancy_id"],int)
            assert r["grade"] in {"junior","middle","senior","lead","unknown"}
            assert r["work_format"] in {"офис","гибрид","удалённо","не указано"}
            assert r["model"]=="regex-v1"
            datetime.fromisoformat(r["answered_at"])
        except (AssertionError,ValueError,TypeError):
            invalid.append(r["vacancy_id"])
    stats=dict(rows=len(rows),expected=len(expected),duplicates=len(rows)-len(actual),missing=sorted(expected-actual),extra=sorted(actual-expected),invalid=invalid)
    assert not invalid,invalid
    write_json("verification.json",stats)
    assert len(rows)==len(expected) and not stats["duplicates"] and actual==expected,stats
    with (OUT/"answers.csv").open("w",encoding="utf-8-sig",newline="") as f:
        w=csv.DictWriter(f,fieldnames=FIELDS);w.writeheader();w.writerows(sorted(rows,key=lambda r:r["vacancy_id"]))
    log(**stats)
def topics():
    a=AdminClient({"bootstrap.servers":BROKER})
    for name,future in a.create_topics([NewTopic(n,1,1) for n in ("vacancies","answers")]).items(): future.result()
if __name__=="__main__":
    globals()[sys.argv[1]]()
