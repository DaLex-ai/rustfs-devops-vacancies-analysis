import subprocess as sp,sys,time,json,os
from pathlib import Path
from datetime import datetime,timezone
root=Path(__file__).resolve().parent
out=root/"results";out.mkdir(exist_ok=True)
def run(cmd): return sp.check_output(cmd,encoding="utf-8",errors="replace",stderr=sp.STDOUT)
def start(role, suffix=""):
    f=open(out/(role+suffix+".jsonl"),"w",encoding="utf-8")
    return sp.Popen([sys.executable,"-X","utf8",str(root/"pipeline.py"),role],stdout=f,stderr=f),f
def snap(label):
    text=run(["docker","exec","lab7-kafka-1","kafka-consumer-groups","--bootstrap-server","localhost:19092","--describe","--group","lab7-decision"])
    with (out/"lag.log").open("a",encoding="utf-8") as f:f.write(f"\n{datetime.now(timezone.utc).isoformat()} {label}\n{text}")
    print(label,text,flush=True)
    return text
def count(role,suffix=""):
    p=out/(role+suffix+".jsonl")
    return sum(1 for l in p.read_text(encoding="utf-8").splitlines() if l.startswith('{"time"')) if p.exists() else 0
def wait_count(role,n,proc,suffix=""):
    while count(role,suffix)<n:
        if proc.poll() is not None: raise RuntimeError(f"{role} crashed")
        time.sleep(1)
def main():
    for _ in range(30):
        try: run([sys.executable,"-X","utf8",str(root/"pipeline.py"),"topics"]);break
        except sp.CalledProcessError as e:
            if "TOPIC_ALREADY_EXISTS" in e.output: break
            time.sleep(2)
    else: raise RuntimeError("Kafka topics unavailable")
    sink,sf=start("sink")
    decision,df=start("decision")
    try:
        prod,pf=start("producer");assert prod.wait()==0;pf.close()
        t=time.monotonic()
        while count("decision")<75:
            if decision.poll() is not None: raise RuntimeError("decision crashed")
            snap("running");time.sleep(5)
        sp.run(["taskkill","/PID",str(decision.pid),"/T","/F"],check=True)
        decision.wait();df.close()
        first=count("decision"); active1=time.monotonic()-t
        snap("stopped")
        time.sleep(120)
        snap("after 120s")
        t=time.monotonic()
        decision,df=start("decision","-restart")
        while not any(json.loads(line).get("total",0)>=150 for line in (out/"sink.jsonl").read_text(encoding="utf-8").splitlines() if line.startswith('{"time"')):
            if decision.poll() is not None or sink.poll() is not None: raise RuntimeError("service crashed")
            snap("restarted");time.sleep(5)
        active2=time.monotonic()-t
        snap("final")
        (out/"metrics.json").write_text(json.dumps(dict(before_stop=first,after_restart=count("decision","-restart"),pause_seconds=120,active_seconds=active1+active2,rate_per_min=150*60/(active1+active2)),indent=2),encoding="utf-8")
        print(run([sys.executable,"-X","utf8",str(root/"pipeline.py"),"verify"]),flush=True)
    finally:
        for p,f in [(decision,df),(sink,sf)]:
            if p.poll() is None:
                sp.run(["taskkill","/PID",str(p.pid),"/T","/F"],check=False)
                p.wait()
            f.close()
if __name__=="__main__":main()
