import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent))
from common import get_spark, lakehouse_root
from pyspark.sql import functions as F

spark = get_spark("check")
spark.sparkContext.setLogLevel("WARN")
root = lakehouse_root()
for layer in ["bronze/events", "silver/transactions", "silver/clients",
              "silver/accounts", "silver/wire_transfers"]:
    try:
        df = spark.read.format("delta").load(f"{root}/{layer}")
        print(f"== {layer}: {df.count()} lignes")
        if "topic" in df.columns:
            df.groupBy("topic").count().show(truncate=False)
    except Exception as e:
        print(f"== {layer}: ABSENT ({type(e).__name__})")
