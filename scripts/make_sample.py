"""
Cree un echantillon aleatoire du dataset PaySim (meme protocole que
data/raw/paysim_sample10.csv) : fraction fixe, graine fixe, tous les steps.

Usage :
    python scripts/make_sample.py --input data/raw/paysim.csv \
        --output data/raw/paysim_sample10.csv --frac 0.10 --seed 42

Le CSV source n'est pas versionne (volumineux) ; ce script documente la
reproductibilite de l'echantillon utilise par le topic Kafka
`transactions_sample` et le bucket `lakehouse-sample`.
"""
import argparse

import pandas as pd


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", required=True)
    ap.add_argument("--output", required=True)
    ap.add_argument("--frac", type=float, default=0.10)
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()

    df = pd.read_csv(args.input)
    sample = df.sample(frac=args.frac, random_state=args.seed)
    sample.to_csv(args.output, index=False)

    n_fraud = int(sample["isFraud"].sum()) if "isFraud" in sample else 0
    print(f"[sample] {len(sample)} lignes ecrites dans {args.output}")
    print(f"[sample] steps {sample['step'].min()}-{sample['step'].max()}, "
          f"fraudes={n_fraud}")
    train = sample[sample["step"] < 600]
    test = sample[sample["step"] >= 600]
    print(f"[sample] TRAIN step<600 : {len(train)} lignes, "
          f"{int(train['isFraud'].sum())} fraudes")
    print(f"[sample] TEST  step>=600: {len(test)} lignes, "
          f"{int(test['isFraud'].sum())} fraudes")


if __name__ == "__main__":
    main()
