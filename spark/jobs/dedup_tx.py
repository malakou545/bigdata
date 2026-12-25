"""Dedup one-shot silver/transactions sur event_id (repare les doublons
issus du chevauchement backfill/stream dans Bronze)."""
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent))
from common import get_spark, lakehouse_root

spark = get_spark("dedup-tx")
spark.sparkContext.setLogLevel("WARN")
p = f"{lakehouse_root()}/silver/transactions"
df = spark.read.format("delta").load(p)
n0 = df.count()
df.dropDuplicates(["event_id"]).write.format("delta").mode("overwrite").save(p)
n1 = spark.read.format("delta").load(p).count()
print(f"[dedup] {n0} -> {n1} lignes", flush=True)
