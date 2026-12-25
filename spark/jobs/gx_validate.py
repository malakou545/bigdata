"""
QUALITE — audit post-ecriture de la couche Silver.

Le gate bloquant GX s'execute dans silver.py AVANT l'ecriture (voir
gx_gate + silver/quarantine). Ce job est un audit de l'etat final :
il rejoue la meme suite GX 0.18 sur les tables Silver fusionnees et
verifie qu'aucun doublon de contenu PaySim ne subsiste.

Resultat : gold/gx_validation_result/*.json + code de sortie != 0 si
l'audit echoue (utilisable comme gate Airflow).
Aucun fallback silencieux : si GX ne peut pas tourner, le job echoue.
"""
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from common import get_spark, lakehouse_root  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
import silver as silver_job  # noqa: E402

ROOT = lakehouse_root()


def audit_content_dedup(spark, df) -> dict:
    """Verifie l'unicite du content_key (dedup sur contenu PaySim)."""
    dup = (df.groupBy("content_key").count()
             .filter(F.col("count") > 1).count())
    return {"expectation": "content_key_unique", "column": "content_key",
            "success": dup == 0, "observed": f"{dup} cles dupliquees"}


def main() -> None:
    spark = get_spark("gx-validate")
    spark.sparkContext.setLogLevel("WARN")

    report = {"validated_at": time.time(), "tables": {}}
    overall = True

    targets = [
        ("transactions", f"{ROOT}/silver/transactions", "transactions"),
        ("wire_transfers", f"{ROOT}/silver/wire_transfers", "wire_transfers"),
        ("clients", f"{ROOT}/silver/clients", "clients"),
        ("accounts", f"{ROOT}/silver/accounts", "accounts"),
    ]
    for name, path, gx_table in targets:
        try:
            df = spark.read.format("delta").load(path)
        except Exception as e:  # noqa: BLE001
            print(f"[gx] {name}: table absente ({e})", flush=True)
            report["tables"][name] = {"success": False, "reason": "missing"}
            overall = False
            continue
        if df.isEmpty():
            print(f"[gx] {name}: vide", flush=True)
            report["tables"][name] = {"success": False, "reason": "empty"}
            overall = False
            continue

        try:
            ok, rep = silver_job.gx_gate(spark, df, gx_table)
        except Exception as e:  # noqa: BLE001
            print(f"[gx] {name}: GX indisponible -> echec ({e})", flush=True)
            report["tables"][name] = {"engine": "great_expectations",
                                      "success": False,
                                      "error": str(e)[:500]}
            overall = False
            continue
        if gx_table == "transactions":
            rep["checks"].append(audit_content_dedup(spark, df))
            rep["success"] = all(c["success"] for c in rep["checks"])
            ok = rep["success"]
        report["tables"][name] = rep
        overall &= ok
        print(f"[gx] {name}: success={rep['success']}", flush=True)

    try:
        q = spark.read.format("delta").load(f"{silver_job.QUARANTINE}/transactions")
        report["quarantine_transactions_rows"] = q.count()
    except Exception:  # noqa: BLE001
        report["quarantine_transactions_rows"] = 0

    out = spark.createDataFrame([(json.dumps(report),)], ["report_json"])
    out.coalesce(1).write.mode("overwrite").json(f"{ROOT}/gold/gx_validation_result")

    print(f"[gx] RESULT overall_success={overall}", flush=True)
    sys.exit(0 if overall else 1)


if __name__ == "__main__":
    main()
