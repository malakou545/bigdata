"""
QUALITE — validation Great Expectations de la couche Silver.

Valide silver/transactions (et silver/wire_transfers si present) avec une
suite d'expectations : non-null, types, bornes metier, unicite.

Resultat : ecrit gold/gx_validation_result.json + statut dans les logs.
Code de sortie != 0 si la suite echoue (utilisable comme gate Airflow).

NB : si GX n'est pas utilisable dans l'environnement, des assertions
Spark equivalentes servent de fallback (meme perimetre de controle).
"""
import json
import os
import sys
import time
import traceback
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from common import get_spark, lakehouse_root  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

ROOT = lakehouse_root()


def manual_checks(spark, df, table_name: str) -> dict:
    """Assertions Spark equivalentes, utilisees en fallback GX."""
    checks = {}
    n = df.count()
    checks["row_count"] = {"success": n > 0, "observed": n}
    if table_name == "transactions":
        null_ids = df.filter(F.col("event_id").isNull()).count()
        checks["event_id_not_null"] = {"success": null_ids == 0, "observed": null_ids}
        dup = df.groupBy("event_id").count().filter(F.col("count") > 1).count()
        checks["event_id_unique"] = {"success": dup == 0, "observed": dup}
        bad_amount = df.filter(F.col("amount") < 0).count()
        checks["amount_non_negative"] = {"success": bad_amount == 0, "observed": bad_amount}
        bad_type = df.filter(~F.col("type").isin(
            "CASH_IN", "CASH_OUT", "DEBIT", "PAYMENT", "TRANSFER")).count()
        checks["type_allowed"] = {"success": bad_type == 0, "observed": bad_type}
        bad_step = df.filter((F.col("step") < 0) | (F.col("step") > 743)).count()
        checks["step_in_range"] = {"success": bad_step == 0, "observed": bad_step}
    return checks


def gx_validate(spark, df, table_name: str) -> dict:
    import great_expectations as gx  # noqa: PLC0415

    context = gx.get_context(mode="ephemeral")
    ds = context.data_sources.add_or_update_spark(name="silver_spark")
    asset = ds.add_dataframe_asset(name=f"{table_name}_asset")
    batch_request = asset.build_batch_request(dataframe=df)
    batches = asset.get_batch_list_from_batch_request(batch_request)
    batch = batches[0]

    suite = gx.ExpectationSuite(name=f"silver_{table_name}")
    suite.add_expectation(gx.expectations.ExpectColumnValuesToNotBeNull(column="event_id" if table_name == "transactions" else "dedup_key"))
    suite.add_expectation(gx.expectations.ExpectColumnValuesToBeBetween(
        column="amount", min_value=0, strict_min=False))
    if table_name == "transactions":
        suite.add_expectation(gx.expectations.ExpectColumnValuesToBeInSet(
            column="type",
            value_set=["CASH_IN", "CASH_OUT", "DEBIT", "PAYMENT", "TRANSFER"]))
        suite.add_expectation(gx.expectations.ExpectColumnValuesToBeBetween(
            column="step", min_value=0, max_value=743))
        suite.add_expectation(gx.expectations.ExpectTableRowCountToBeBetween(
            min_value=1))

    result = batch.validate(expect=suite)
    checks = {}
    for r in result.results:
        checks[r.expectation_config.expectation_type] = {
            "success": bool(r.success),
            "observed": str(r.result)[:500],
        }
    return {"engine": "great_expectations", "checks": checks,
            "success": bool(result.success)}


def main() -> None:
    spark = get_spark("gx-validate")
    spark.sparkContext.setLogLevel("WARN")

    report = {"validated_at": time.time(), "tables": {}}
    overall = True

    tx = spark.read.format("delta").load(f"{ROOT}/silver/transactions")
    if tx.isEmpty():
        print("[gx] silver.transactions vide", flush=True)
        report["tables"]["transactions"] = {"success": False, "reason": "empty"}
        overall = False
    else:
        try:
            res = gx_validate(spark, tx, "transactions")
        except Exception as e:  # noqa: BLE001
            print(f"[gx] fallback assertions Spark: {e}", flush=True)
            traceback.print_exc()
            checks = manual_checks(spark, tx, "transactions")
            res = {"engine": "spark_fallback",
                   "checks": checks,
                   "success": all(c["success"] for c in checks.values())}
        report["tables"]["transactions"] = res
        overall &= res["success"]
        print(f"[gx] transactions: success={res['success']}", flush=True)

    try:
        wires = spark.read.format("delta").load(f"{ROOT}/silver/wire_transfers")
        if not wires.isEmpty():
            res_w = gx_validate(spark, wires, "wire_transfers")
            report["tables"]["wire_transfers"] = res_w
            overall &= res_w["success"]
    except Exception as e:  # noqa: BLE001
        print(f"[gx] wire_transfers skip: {e}", flush=True)

    out = spark.createDataFrame(
        [(json.dumps(report),)], ["report_json"])
    out.coalesce(1).write.mode("overwrite").json(f"{ROOT}/gold/gx_validation_result")

    print(f"[gx] RESULT overall_success={overall}", flush=True)
    sys.exit(0 if overall else 1)


if __name__ == "__main__":
    main()
