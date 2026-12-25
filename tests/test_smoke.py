"""Tests de non-regression legers (sans Docker).

Couvrent les regles metier critiques du CDC :
- aucune colonne de solde PaySim ni derivee dans les features ML
- dedup Silver sur le contenu d'origine (content_key), pas event_id
- gate GX bloquant defini pour les 4 tables Silver
"""
import sys
from pathlib import Path

import pytest

JOBS = Path(__file__).resolve().parent.parent / "spark" / "jobs"
sys.path.insert(0, str(JOBS))

try:
    import feature_cols  # noqa: F401
    import silver  # noqa: F401
    HAS_SPARK_DEPS = True
except ImportError:
    HAS_SPARK_DEPS = False

requires_spark_deps = pytest.mark.skipif(
    not HAS_SPARK_DEPS,
    reason="pyspark/delta absents de l'hote — executer dans le conteneur spark")

FORBIDDEN_FEATURE_COLS = {
    "oldbalanceOrg", "newbalanceOrg", "oldbalanceDest", "newbalanceDest",
    "balance_ratio_org", "balance_ratio_dest", "balance_diff_org",
    "isFraud",
}


@requires_spark_deps
def test_feature_cols_exclut_soldes():
    leaked = FORBIDDEN_FEATURE_COLS & set(feature_cols.NUMERIC_COLS)
    assert not leaked, f"colonnes interdites dans NUMERIC_COLS: {leaked}"


@requires_spark_deps
def test_silver_dedup_sur_contenu():
    assert "isFraud" in silver.PAYSIM_CONTENT_COLS
    assert "amount" in silver.PAYSIM_CONTENT_COLS
    assert "step" in silver.PAYSIM_CONTENT_COLS
    # les noms PII restent dans le contenu (hash later), pas de fuite
    assert "nameOrig" in silver.PAYSIM_CONTENT_COLS


@requires_spark_deps
def test_gx_expectations_couvertes():
    for table in ("transactions", "wire_transfers", "clients", "accounts"):
        checks = silver.gx_expectations(table)
        assert checks, f"aucune expectation GX pour {table}"
        assert all(isinstance(c, tuple) and len(c) == 2 for c in checks)


def test_jobs_python_syntaxe():
    import py_compile
    for f in JOBS.glob("*.py"):
        py_compile.compile(str(f), doraise=True)


def test_dag_syntaxe():
    import py_compile
    dag = Path(__file__).resolve().parent.parent / "airflow" / "dags" / "aml_pipeline.py"
    py_compile.compile(str(dag), doraise=True)
