import json,re,csv
from pathlib import Path
from datetime import datetime
from collections import Counter
root=Path(__file__).resolve().parent;out=root/"results"
def records(name):
    return [json.loads(l) for l in (out/name).read_text(encoding="utf-8").splitlines() if l.startswith('{"time"')]
p=records("producer.jsonl")
d=records("decision.jsonl")+records("decision-restart.jsonl")
s=records("sink.jsonl")+records("sink-batch.jsonl")
assert len(p)==150 and len(d)==150
assert [x["offset"] for x in d]==list(range(150))
assert {x["sent"] for x in p}=={x["vacancy_id"] for x in d}
assert s[-1]["total"]==150
lag=[];timestamp=None
for line in (out/"lag.log").read_text(encoding="utf-8").splitlines():
    if re.match(r"^\d{4}-\d\d-\d\dT",line):timestamp=line.split()[0]
    if line.startswith("lab7-decision"):
        fields=line.split()
        if fields[5].isdigit():lag.append([timestamp,int(fields[5]),int(fields[3]),int(fields[4])])
assert lag[-1][1]==0
with (out/"lag.csv").open("w",newline="",encoding="utf-8") as f:
    w=csv.writer(f);w.writerow(["time","lag","current_offset","log_end_offset"]);w.writerows(lag)
with (out/"sink_progress.csv").open("w",newline="",encoding="utf-8") as f:
    w=csv.writer(f);w.writerow(["time","written","end_to_end_backlog"]);w.writerows([[x["time"],x["total"],150-x["total"]] for x in s])
dt=lambda a,b:(datetime.fromisoformat(b)-datetime.fromisoformat(a)).total_seconds()
wall=dt(p[0]["time"],s[-1]["time"])
m=json.loads((out/"metrics.json").read_text())
m.update(wall_seconds=wall,wall_rate_per_min=9000/wall,peak_observed_lag=max(x[1] for x in lag),final_lag=lag[-1][1],grade_counts=dict(Counter(x["grade"] for x in d)),format_counts=dict(Counter(x["work_format"] for x in d)))
(out/"metrics.json").write_text(json.dumps(m,ensure_ascii=False,indent=2),encoding="utf-8")
print(json.dumps(m,ensure_ascii=False))
