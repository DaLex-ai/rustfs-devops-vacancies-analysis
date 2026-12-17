from pathlib import Path
import nbformat
from nbclient import NotebookClient

p = Path(__file__).with_name("rk1_spark_pairs.ipynb")
nb = nbformat.read(p, as_version=4)
nbformat.validate(nb)
print("Executing notebook with Jupyter kernel...", flush=True)
NotebookClient(nb, timeout=300, kernel_name="python3",
               resources={"metadata":{"path":str(p.parent.parent)}}).execute()
nbformat.validate(nb)
nbformat.write(nb, p)
print("Notebook executed successfully; all cells passed.", flush=True)
