import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent))
from common import get_spark, lakehouse_root
from pyspark.sql import functions as F

spark = get_spark("check-silver")
spark.sparkContext.setLogLevel("WARN")
root = lakehouse_root()
total = 0
for t in ["transactions", "clients", "accounts", "wire_transfers"]:
    try:
        df = spark.read.format("delta").load(f"{root}/silver/{t}")
        n = df.count()
        total += n
        print(f"silver.{t}: {n}")
        if t == "transactions":
            df.agg(F.countDistinct("event_id").alias("distinct_event_id"),
                   F.countDistinct("content_key").alias("distinct_content_key")
                   ).show(truncate=False)
    except Exception as e:
        print(f"silver.{t}: ABSENT ({type(e).__name__})")
print(f"TOTAL silver: {total}")
