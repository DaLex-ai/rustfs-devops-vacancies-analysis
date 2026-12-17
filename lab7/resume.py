from run import *
def kill(pid):
    sp.run(["taskkill","/PID",str(pid),"/T","/F"],check=False)
def main():
    sink,sf=start("sink","-batch")
    while count("decision")<75:
        snap("running");time.sleep(3)
    kill(int(sys.argv[1]))
    first=count("decision")
    snap("stopped")
    time.sleep(120)
    snap("after 120s")
    decision,df=start("decision","-restart")
    try:
        while count("decision","-restart")+first<150:
            if decision.poll() is not None or sink.poll() is not None: raise RuntimeError("service crashed")
            snap("restarted");time.sleep(5)
        while True:
            if sink.poll() is not None: raise RuntimeError("sink crashed")
            lines=[json.loads(l) for l in (out/"sink-batch.jsonl").read_text(encoding="utf-8").splitlines() if l.startswith('{"time"')]
            if lines and lines[-1]["total"]>=150:break
            time.sleep(5)
        snap("final")
        firstrows=[json.loads(l) for l in (out/"decision.jsonl").read_text(encoding="utf-8").splitlines() if l.startswith('{"time"')]
        lastrows=[json.loads(l) for l in (out/"decision-restart.jsonl").read_text(encoding="utf-8").splitlines() if l.startswith('{"time"')]
        dt=lambda a,b:(datetime.fromisoformat(b["time"])-datetime.fromisoformat(a["time"])).total_seconds()
        active=dt(firstrows[0],firstrows[-1])+dt(lastrows[0],lastrows[-1])+3
        (out/"metrics.json").write_text(json.dumps(dict(before_stop=first,after_restart=len(lastrows),pause_seconds=120,active_seconds=active,rate_per_min=150*60/active,last_before=firstrows[-1]["offset"],first_after=lastrows[0]["offset"]),indent=2),encoding="utf-8")
        print(run([sys.executable,"-X","utf8",str(root/"pipeline.py"),"verify"]),flush=True)
    finally:
        kill(decision.pid);kill(sink.pid);df.close();sf.close()
if __name__=="__main__":main()
