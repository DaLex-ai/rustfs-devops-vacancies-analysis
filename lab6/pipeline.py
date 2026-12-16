import csv
import json
import os
import re
from pathlib import Path
from datetime import date, timedelta
from urllib.request import urlopen
import xml.etree.ElementTree as ET

import boto3
import pyarrow as pa
import pyarrow.csv as pacsv
from pyiceberg.catalog import load_catalog
from pyiceberg.schema import Schema
from pyiceberg.types import NestedField, StringType
from pyiceberg.partitioning import PartitionSpec, PartitionField
from pyiceberg.transforms import MonthTransform


ROOT = Path(__file__).resolve().parent
BASE = ROOT.parent
DATA = Path(os.getenv("VACANCIES_CSV", r"C:\rustfs-lab\dataset\vacancies.csv"))
CAT = Path(os.getenv("ICEBERG_CATALOG", r"C:\rustfs-lab\iceberg-catalog.sqlite"))
OUT = ROOT / "results"
OUT.mkdir(exist_ok=True)
NS = os.getenv("ICEBERG_NAMESPACE", "hw6")
BUCKET = os.getenv("ICEBERG_BUCKET", "hw6-lake")
ENDPOINT = os.getenv("S3_ENDPOINT", "http://localhost:9000")
EXPECTED = 229388

def connect():
    # Read the existing local RustFS configuration, never print credentials.
    config_path = DATA.parent.parent / "compose.yaml"
    config = config_path.read_text(encoding="utf-8") if config_path.exists() else ""
    def secret(env, key):
        value = os.getenv(env)
        if value:
            return value
        match = re.search(rf'{key}:\s*["\']?([^"\'\s]+)', config)
        if not match:
            raise RuntimeError(f"Set {env} or configure {config_path}")
        return match.group(1)
    access = secret("AWS_ACCESS_KEY_ID", "RUSTFS_ACCESS_KEY")
    password = secret("AWS_SECRET_ACCESS_KEY", "RUSTFS_SECRET_KEY")
    s3 = boto3.client("s3", endpoint_url=ENDPOINT, aws_access_key_id=access,
                      aws_secret_access_key=password, region_name="us-east-1")
    if BUCKET not in [b["Name"] for b in s3.list_buckets()["Buckets"]]:
        s3.create_bucket(Bucket=BUCKET)
    catalog = load_catalog("lake", type="sql", uri="sqlite:///" + CAT.as_posix(),
                           warehouse=f"s3://{BUCKET}/warehouse",
                           **{"s3.endpoint": ENDPOINT, "s3.access-key-id": access,
                              "s3.secret-access-key": password, "s3.region": "us-east-1"})
    if (NS,) not in catalog.list_namespaces():
        catalog.create_namespace(NS)
    return catalog, s3

def bronze(catalog):
    name = f"{NS}.bronze"
    with DATA.open(encoding="utf-8-sig", newline="") as f:
        cols = next(csv.reader(f))
    schema = Schema(*[NestedField(i+1, c, StringType(), required=False) for i,c in enumerate(cols)])
    table = catalog.create_table_if_not_exists(name, schema,
              properties={"write.parquet.compression-codec": "zstd"})
    existing = table.scan().count()
    if existing == EXPECTED:
        return table
    if existing > EXPECTED:
        raise RuntimeError(f"Bronze exceeds expected source rows: {existing}")
    reader = pacsv.open_csv(DATA, read_options=pacsv.ReadOptions(block_size=32*1024*1024),
                            parse_options=pacsv.ParseOptions(newlines_in_values=True),
                            convert_options=pacsv.ConvertOptions(column_types={c:pa.string() for c in cols},
                                                               strings_can_be_null=False))
    count = 0
    for batch in reader:
        start = count
        count += batch.num_rows
        if count <= existing:
            continue
        if start < existing:
            batch = batch.slice(existing-start)
        table.append(pa.Table.from_batches([batch]))
        print("bronze", count, flush=True)
    assert count == EXPECTED, count
    return table

def fx_rates():
    path = OUT / "exchange_rates.csv"
    if not path.exists():
        codes = {"USD":"R01235", "EUR":"R01239", "BYR":"R01090B"}
        records = []
        for code, ident in codes.items():
            url = f"https://www.cbr.ru/scripts/XML_dynamic.asp?date_req1=01/12/2023&date_req2=30/09/2024&VAL_NM_RQ={ident}"
            root = ET.fromstring(urlopen(url, timeout=60).read())
            dates = {date.fromisoformat("-".join(x.attrib["Date"].split(".")[::-1])):
                     float(x.findtext("Value").replace(",","."))/int(x.findtext("Nominal"))
                     for x in root.findall("Record")}
            assert dates, code
            day = min(dates)
            latest = dates[day]
            while day <= date(2024,9,30):
                latest = dates.get(day, latest)
                records.append((day.isoformat(),code,latest))
                day += timedelta(days=1)
        with path.open("w",encoding="utf-8",newline="") as f:
            w=csv.writer(f); w.writerow(["day","currency_code","rub_rate"]); w.writerows(records)
    return path

def silver_data(raw, spark):
    seg = raw.filter(F.trim("role") == "DevOps-инженер")
    assert seg.count() == 5158
    # Keep original fields; IDs are identifiers rather than quantities.
    typed = (seg.withColumn("published_date", F.to_date("published_at"))
             .withColumn("snapshot_day", F.to_date("snapshot_date"))
             .withColumn("skills", F.array_sort(F.array_distinct(F.filter(
                 F.transform(F.split(F.coalesce("key_skills", F.lit("")), ";"), lambda x:F.trim(x)),
                 lambda x:x != ""))))
             .withColumn("low", F.expr("try_cast(replace(trim(salary_from), ',', '.') as double)"))
             .withColumn("high", F.expr("try_cast(replace(trim(salary_to), ',', '.') as double)"))
             .withColumn("currency_code", F.upper(F.trim("currency")))
             .withColumn("gross_flag", F.expr("try_cast(gross as boolean)")))
    rate = spark.createDataFrame(pacsv.read_csv(fx_rates()))
    rate = rate.withColumn("day",F.to_date("day"))
    typed = typed.join(F.broadcast(rate), (typed.published_date==rate.day)&
                       (typed.currency_code==rate.currency_code),"left").drop(rate.currency_code).drop("day")
    typed = typed.withColumn("rub_rate", F.when(F.col("currency_code").isin("RUR","RUB"),1.0)
                            .otherwise(F.col("rub_rate")))
    has_salary = F.col("low").isNotNull() | F.col("high").isNotNull()
    valid_bounds = ((F.col("low").isNull() | (F.col("low")>0)) &
                    (F.col("high").isNull() | (F.col("high")>0)) &
                    (F.col("low").isNull() | F.col("high").isNull() | (F.col("low")<=F.col("high"))))
    midpoint = F.when(F.col("low").isNotNull() & F.col("high").isNotNull(),
                      (F.col("low")+F.col("high"))/2).otherwise(F.coalesce("low","high"))
    rub = midpoint * F.col("rub_rate")
    # 2023-24 simplified resident NDFL: 13% up to annual 5m, 15% above.
    # Annualized monthly offer; no individual deductions or other income assumed.
    tax = (F.least(rub*12,F.lit(5_000_000))*0.13 +
           F.greatest(rub*12-5_000_000,F.lit(0))*0.15)/12
    net = F.when(F.col("gross_flag"),rub-tax).otherwise(rub)
    typed = typed.withColumn("hw3_salary",F.when(valid_bounds & F.col("currency_code").isin("RUR","RUB") &
                         (F.col("gross_flag")==False),midpoint))
    typed = typed.withColumn("net_candidate",F.when(has_salary & valid_bounds &
                    F.col("gross_flag").isNotNull() & F.col("rub_rate").isNotNull(),net))
    # DQ checks are separate from exclusion policy: invalid salary becomes null, not lost vacancy.
    checks = {
        # Missing ID prevents counting distinct vacancies.
        "missing_id":F.col("vacancy_id").isNull() | (F.trim("vacancy_id")==""),
        # Missing or future date cannot be partitioned reliably.
        "invalid_date":F.col("published_date").isNull() | (F.col("published_date")>F.current_date()),
        # Invalid ranges catch negative/reversed salary offers.
        "invalid_bounds":has_salary & ~valid_bounds,
        # Detect malformed string amounts that silently cast to null.
        "bad_numeric":((F.length(F.trim("salary_from"))>0)&F.col("low").isNull()) |
                      ((F.length(F.trim("salary_to"))>0)&F.col("high").isNull()),
        # Unknown currency/gross flag must not masquerade as a net RUB salary.
        "missing_salary_metadata":has_salary & (F.col("gross_flag").isNull() | F.col("rub_rate").isNull()),
        # Catch extreme offers / unit errors; preserve vacancy counts.
        "salary_outlier":F.col("net_candidate").isNotNull() & ~F.col("net_candidate").between(10000,2000000),
        # Empty/duplicate tokens would inflate combinations.
        "bad_skills":(F.size("skills")!=F.size(F.array_distinct("skills"))) | F.exists("skills",lambda x:x=="")
    }
    typed = typed.cache()
    stats = typed.agg(*[F.sum(F.when(v,1).otherwise(0)).alias(k) for k,v in checks.items()]).first().asDict()
    stats["duplicate_ids"]=typed.count()-typed.select("vacancy_id").distinct().count()
    print("DQ",stats,flush=True)
    assert stats["duplicate_ids"]==0
    clean = (typed.filter(~checks["missing_id"] & ~checks["invalid_date"] & ~checks["bad_skills"])
             .withColumn("salary_net_rub",F.when(F.col("net_candidate").between(10000,2000000) & ~checks["bad_numeric"],F.col("net_candidate")))
             .drop("net_candidate"))
    return clean, stats

def aggregate(silver):
    global F
    from pyspark.sql import functions as F
    # Indices via posexplode; strict increasing order yields each set once.
    s = silver.select("vacancy_id","skills","salary_net_rub","hw3_salary")
    a=s.select("*",F.posexplode("skills").alias("i","a"))
    b=a.select("*",F.posexplode("skills").alias("j","b")).filter("i < j")
    c=b.select("*",F.posexplode("skills").alias("k","c")).filter("j < k")
    groups = []
    for n,df,cols in [(1,a,["a"]),(2,b,["a","b"]),(3,c,["a","b","c"])]:
        groups.append(df.select("vacancy_id","salary_net_rub","hw3_salary",
                                 F.lit(n).alias("stack_size"),F.array(*cols).alias("stack")))
    all_rows=groups[0].unionByName(groups[1]).unionByName(groups[2])
    return all_rows.groupBy("stack_size","stack").agg(
        F.count("*").alias("vacancy_count"), F.count("salary_net_rub").alias("salary_count"),
        F.median("salary_net_rub").alias("median_raw"),
        F.count("hw3_salary").alias("hw3_salary_count"),F.median("hw3_salary").alias("hw3_median"))

def gold_version(agg, threshold):
    from pyspark.sql import functions as F
    return agg.select("stack_size","stack","vacancy_count","salary_count",
                      F.when(F.col("salary_count")>=threshold,F.col("median_raw")).alias("median_rub"),
                      F.lit(threshold).alias("threshold"))

def put(catalog, name, arrow, partition=False):
    # Iceberg schema IDs assigned by catalog.
    if partition:
        from pyiceberg.io.pyarrow import _pyarrow_to_schema_without_ids
        schema = _pyarrow_to_schema_without_ids(arrow.schema)
        from pyiceberg.schema import assign_fresh_schema_ids
        schema = assign_fresh_schema_ids(schema)
        spec=PartitionSpec(PartitionField(source_id=schema.find_field("published_date").field_id,
                            field_id=1000,transform=MonthTransform(),name="publication_month"))
        table=catalog.create_table_if_not_exists(name,schema,partition_spec=spec)
    else:
        table=catalog.create_table_if_not_exists(name,arrow.schema)
    if table.current_snapshot() is None:
        table.append(arrow)
    else:
        table.overwrite(arrow)
    return table

def save_json(name, data):
    (OUT/name).write_text(json.dumps(data,ensure_ascii=False,indent=2,default=str),encoding="utf-8")

def reconcile(agg):
    rows=agg.collect()
    actual={(r.stack_size,tuple(r.stack)):r for r in rows}
    summary={}
    top=[]
    for n in (1,2,3):
        def read(path):
            with path.open(encoding="utf-8-sig",newline="") as f:
                return {tuple(row[f"skill_{i}"] for i in range(1,n+1)):row for row in csv.DictReader(f)}
        counts=read(BASE/"results"/"duckdb"/f"skills_{n}.csv")
        salaries=read(BASE/"results"/"salary"/f"salary_{n}.csv")
        current={k:r for (size,k),r in actual.items() if size==n}
        count_diff=sum(k not in current or current[k].vacancy_count!=int(v["count"]) for k,v in counts.items())
        count_diff+=len(current.keys()-counts.keys())
        salary_diff=sum(k not in current or current[k].hw3_salary_count!=int(v["salary_n"]) or
                        abs(current[k].hw3_median-float(v["median_rub"]))>0.011 for k,v in salaries.items())
        salary_diff+=sum(r.hw3_salary_count>0 for k,r in current.items() if k not in salaries)
        summary[n]={"groups":len(current),"old_groups":len(counts),"frequency_mismatches":count_diff,
                    "old_salary_mismatches":salary_diff}
        for k,r in sorted(current.items(),key=lambda kv:(-kv[1].vacancy_count,kv[0]))[:10]:
            top.append({"size":n,"stack":k,"count":r.vacancy_count,"hw3_count":counts.get(k,{}).get("count"),
                        "old_salary_n":r.hw3_salary_count,"old_median":r.hw3_median if r.hw3_salary_count>=30 else None,
                        "new_salary_n":r.salary_count,"new_median":r.median_raw if r.salary_count>=30 else None})
    save_json("reconciliation.json",summary);save_json("top10.json",top)
    print("reconciliation",summary,flush=True)
    return summary

def main():
    global SparkSession, F
    catalog,s3=connect()
    b=bronze(catalog)
    print("bronze complete",b.scan().count(),flush=True)
    if "--bronze-only" in os.sys.argv:
        return
    from pyspark.sql import SparkSession, functions as F
    os.environ.setdefault("SPARK_LOCAL_IP","127.0.0.1")
    os.environ.setdefault("PYSPARK_PYTHON",os.sys.executable)
    spark=(SparkSession.builder.master(os.getenv("SPARK_MASTER","local[2]")).appName("HW6 Lakehouse")
           .config("spark.driver.memory",os.getenv("SPARK_DRIVER_MEMORY","1g")).config("spark.sql.shuffle.partitions","16")
           .config("spark.sql.ansi.enabled","false").config("spark.ui.enabled","false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        # On Windows, Hadoop native filesystem listing is unavailable. Transfer
        # bounded Iceberg Arrow batches directly into Spark; Spark performs the
        # segment filter on every batch, not Python or Arrow.
        selected=[]
        scanned=0
        for i,batch in enumerate(b.scan().to_arrow_batch_reader()):
            scanned += batch.num_rows
            chunk=spark.createDataFrame(pa.Table.from_batches([batch]))
            filtered=chunk.filter(F.trim("role")=="DevOps-инженер").toArrow()
            if filtered.num_rows:
                selected.append(filtered)
            print("spark bronze scan",scanned,flush=True)
        assert scanned==EXPECTED
        raw=spark.createDataFrame(pa.concat_tables(selected))
        silver,dq=silver_data(raw,spark)
        silver=silver.cache()
        print("silver",silver.count(),flush=True)
        st=put(catalog,f"{NS}.silver",silver.toArrow(),True)
        save_json("dq.json",dq)
        save_json("partitions.json",st.inspect.partitions().to_pylist())
        save_json("schemas.json",{"bronze":str(b.schema()),"silver":str(st.schema()),"silver_partition_spec":str(st.spec())})
        # Read Silver through Iceberg before Gold computation.
        clean=spark.createDataFrame(st.scan().to_arrow())
        agg=aggregate(clean).cache()
        print("gold groups",agg.count(),flush=True)
        reconcile(agg)
        name=f"{NS}.gold"
        if catalog.table_exists(name) and "hw3" in catalog.load_table(name).metadata.refs:
            g=catalog.load_table(name)
            # A retry after a tagged commit must retain the original reference.
            if g.current_snapshot().snapshot_id == g.snapshot_by_name("hw3").snapshot_id:
                g.overwrite(gold_version(agg,10).toArrow())
        else:
            g=put(catalog,name,gold_version(agg,30).toArrow())
            old_id=g.current_snapshot().snapshot_id
            g.manage_snapshots().create_tag(old_id,"hw3").commit()
            g.refresh()
            g.overwrite(gold_version(agg,10).toArrow())
        g.refresh()
        old=g.snapshot_by_name("hw3").snapshot_id
        before=spark.createDataFrame(g.scan(snapshot_id=old).to_arrow())
        after=spark.createDataFrame(g.scan().to_arrow())
        joined=before.alias("o").join(after.alias("n"),["stack_size","stack"])
        compare=joined.groupBy("stack_size").agg(F.count("*").alias("groups"),
            F.count("o.median_rub").alias("old_visible"),F.count("n.median_rub").alias("new_visible"),
            F.sum(F.when(F.col("o.median_rub").isNull()&F.col("n.median_rub").isNotNull(),1).otherwise(0)).alias("newly_visible"),
            F.sum(F.when(F.col("o.median_rub").isNotNull()&~F.col("o.median_rub").eqNullSafe(F.col("n.median_rub")),1).otherwise(0)).alias("changed_existing"),
            F.sum(F.when(F.col("o.vacancy_count")!=F.col("n.vacancy_count"),1).otherwise(0)).alias("changed_counts"))
        comparison=[r.asDict() for r in compare.collect()]
        assert len(comparison)==3 and all(r["changed_existing"]==0 and r["changed_counts"]==0 and r["groups"]>0 for r in comparison)
        assert before.count()==after.count()==agg.count()
        save_json("version_comparison.json",comparison)
        save_json("snapshots.json",g.inspect.snapshots().to_pylist())
        save_json("refs.json",{k:v.model_dump() for k,v in g.metadata.refs.items()})
        objects=[]
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET):
            objects.extend({"key":x["Key"],"size":x["Size"]} for x in page.get("Contents",[]))
        save_json("s3_objects.json",objects)
        save_json("tables.json",{"catalog":str(CAT),"bronze":b.location(),"silver":st.location(),"gold":g.location(),
                 "bronze_rows":b.scan().count(),"silver_rows":st.scan().count(),"gold_rows":g.scan().count()})
        for label,df in [("hw3",before),("current",after)]:
            sample=[]
            for n in (1,2,3):
                sample.extend(r.asDict() for r in df.filter(F.col("stack_size")==n).orderBy(F.desc("vacancy_count"),"stack").limit(10).collect())
            save_json(f"{label}_query.json",sample)
        print("DONE",flush=True)
    finally:
        spark.stop()

if __name__=="__main__":
    main()
