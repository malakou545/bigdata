#!/usr/bin/env bash
# Telecharge le dataset public PaySim (CC BY-SA 4.0) depuis HuggingFace
# dans data/raw/paysim.csv (~470 Mo). Le dataset Kaggle officiel exige
# une authentification ; ce miroir HF est identique.
set -euo pipefail

mkdir -p data/raw
OUT="data/raw/paysim.csv"
URL="https://huggingface.co/datasets/theman10/paysim/resolve/main/paysim.csv"

if [ -s "$OUT" ]; then
  echo "[dataset] $OUT existe deja ($(du -h "$OUT" | cut -f1))"
  exit 0
fi

echo "[dataset] telechargement de PaySim.csv (~470 Mo)..."
curl -fL --retry 3 -C - "$URL" -o "$OUT"
echo "[dataset] OK : $(du -h "$OUT" | cut -f1)"
head -2 "$OUT"
