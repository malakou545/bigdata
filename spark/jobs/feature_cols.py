"""Definition partagee du vecteur de features ML (train + scoring)."""
from pyspark.ml.feature import VectorAssembler

# Colonnes numeriques/utilisees par le modele (issues de gold.features).
# Les colonnes de solde PaySim (old/newbalance*) et leurs derivees
# (ratios, differences) sont exclues : elles font fuite vers le label
# et ne sont pas des features metier legitimes pour la detection.
NUMERIC_COLS = [
    "amount_log",
    "prior_tx_count",
    "prior_amount_sum",
    "tx_hour",
    "is_merchant_dest",
    "is_transfer",
    "is_cash_out",
    "is_cash_in",
    "is_payment",
    "is_debit",
]

LABEL_COL = "label"


def build_assembler() -> VectorAssembler:
    bool_cols = ["is_merchant_dest", "is_transfer", "is_cash_out",
                 "is_cash_in", "is_payment", "is_debit"]
    cols = [c for c in NUMERIC_COLS if c not in bool_cols] + \
           [c.cast("double") for c in bool_cols]
    # VectorAssembler n'accepte pas de cast inline -> on caste en amont
    return VectorAssembler(inputCols=NUMERIC_COLS, outputCol="features")


def prepare_features(df):
    """Caste les booleens en double et assemble le vecteur."""
    bool_cols = ["is_merchant_dest", "is_transfer", "is_cash_out",
                 "is_cash_in", "is_payment", "is_debit"]
    for c in bool_cols:
        df = df.withColumn(c, df[c].cast("double"))
    return build_assembler().transform(df)
