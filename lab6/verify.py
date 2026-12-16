"""Independent read-only sanity checks of the persisted Iceberg tables."""
from collections import Counter
from pipeline import connect, save_json, NS, EXPECTED

def main():
    c,_=connect()
    b=c.load_table(f"{NS}.bronze")
    s=c.load_table(f"{NS}.silver")
    g=c.load_table(f"{NS}.gold")
    assert b.scan().count()==EXPECTED
    assert s.scan().count()==5158
    old=g.scan(snapshot_id=g.snapshot_by_name("hw3").snapshot_id).to_arrow()
    new=g.scan().to_arrow()
    assert old.num_rows==new.num_rows==176674
    assert set(old["threshold"].to_pylist())=={30}
    assert set(new["threshold"].to_pylist())=={10}
    salaries=s.scan(selected_fields=("salary_net_rub","hw3_salary","skills")).to_arrow()
    counts={"salary_net_rub":salaries.num_rows-salaries["salary_net_rub"].null_count,
            "hw3_salary":salaries.num_rows-salaries["hw3_salary"].null_count,
            "with_skills":sum(bool(x) for x in salaries["skills"].to_pylist())}
    assert counts["hw3_salary"]==762 and counts["with_skills"]==3534
    a={(r["stack_size"],tuple(r["stack"])):r for r in old.to_pylist()}
    examples=[]
    added=Counter()
    for r in new.to_pylist():
        key=(r["stack_size"],tuple(r["stack"]))
        prev=a[key]
        assert r["vacancy_count"]==prev["vacancy_count"]
        assert r["salary_count"]==prev["salary_count"]
        assert (r["median_rub"] is not None)==(r["salary_count"]>=10)
        assert (prev["median_rub"] is not None)==(prev["salary_count"]>=30)
        if prev["median_rub"] is not None:
            assert prev["median_rub"]==r["median_rub"]
        if prev["median_rub"] is None and r["median_rub"] is not None:
            added[key[0]]+=1
            if added[key[0]]<=5:
                examples.append({"stack_size":key[0],"stack":key[1],"salary_count":r["salary_count"],
                                 "old_median":None,"new_median":r["median_rub"]})
    save_json("verification.json",{"silver_counts":counts,"newly_visible":dict(added),
                                    "examples":examples,"status":"PASS"})
    print("PASS",counts,dict(added))

if __name__=="__main__":
    main()
