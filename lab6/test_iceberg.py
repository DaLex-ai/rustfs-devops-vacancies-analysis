import datetime
import pyarrow as pa
from pyiceberg.catalog import load_catalog
from pipeline import put

def test_partition_and_time_travel(tmp_path):
    p=tmp_path.as_posix()
    catalog=load_catalog("test",type="sql",uri="sqlite:///"+p+"/catalog.sqlite",
                         warehouse="file://"+p+"/warehouse")
    catalog.create_namespace("test")
    silver=put(catalog,"test.silver",pa.table({
        "published_date":[datetime.date(2024,1,1),datetime.date(2024,2,1)],
        "skills":[["a"],["b"]]}),True)
    assert silver.inspect.partitions().num_rows==2
    gold=put(catalog,"test.gold",pa.table({"n":[1,2]}))
    gold.manage_snapshots().create_tag(gold.current_snapshot().snapshot_id,"hw3").commit()
    gold.refresh()
    gold.overwrite(pa.table({"n":[3]}))
    gold.refresh()
    assert gold.scan(snapshot_id=gold.snapshot_by_name("hw3").snapshot_id).to_arrow()["n"].to_pylist()==[1,2]
    assert gold.scan().to_arrow()["n"].to_pylist()==[3]
    assert len(gold.snapshots())>=2
    catalog.engine.dispose()
