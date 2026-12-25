"""
Generateur d'evenements metier temps reel -> Postgres (core banking).
Debezium capture les INSERT/UPDATE via CDC (wal_level=logical) vers Kafka.

Trois flux metier :
  - clients   : mises a jour KYC / ratings (donnees personnelles -> RGPD)
  - accounts  : mouvements de solde
  - wire_transfers : virements internationaux (scenarios LCB-FT :
    smurfing <= 10k, corridors a risque, beneficiaires hotspots)

Usage : python cdc_writer.py --pg-dsn postgresql://aml:aml@postgres:5432/bank
"""
import argparse
import random
import time
import uuid

import psycopg2

COUNTRIES_RISK = {
    "FR": "LOW", "ES": "LOW", "DE": "LOW", "IT": "MEDIUM",
    "TN": "HIGH", "DZ": "HIGH", "MA": "HIGH", "NG": "HIGH",
    "PA": "HIGH", "KY": "HIGH", "SC": "HIGH",
}
FIRST = ["Amine", "Sara", "Karim", "Lea", "Yanis", "Ines", "Omar", "Nour",
         "Meriem", "Bilal", "Amina", "Reda", "Salma", "Mehdi", "Yasmine", "Anas"]
LAST = ["Benali", "Mansouri", "Haddad", "Dubois", "Kaci", "Cherif", "Farah",
        "Bensaid", "Trabelsi", "Boudiaf", "Hamidi", "Cherif", "Larbi", "Saidi"]
PURPOSES = ["TRADE", "CONSULTING", "INVESTMENT", "FAMILY_SUPPORT",
            "REAL_ESTATE", "INVOICE_PAYMENT", "OTHER"]

SMURFING_THRESHOLD = 10000.0


def rand_client_ref(cur) -> str:
    cur.execute("SELECT client_ref FROM clients ORDER BY random() LIMIT 1")
    row = cur.fetchone()
    return row[0] if row else "CLI-0001"


def rand_account_ref(cur) -> str:
    cur.execute("SELECT account_ref FROM accounts ORDER BY random() LIMIT 1")
    row = cur.fetchone()
    return row[0] if row else "ACC-0001"


def aml_scenario(rng: random.Random) -> dict:
    """Genere un virement aux caracteristiques typiques de blanchiment."""
    scenario = rng.choices(
        ["smurfing", "high_risk_corridor", "structuring_burst", "normal"],
        weights=[0.30, 0.25, 0.20, 0.25],
    )[0]
    if scenario == "smurfing":
        amount = round(rng.uniform(8000, 9999), 2)
    elif scenario == "high_risk_corridor":
        amount = round(rng.uniform(15000, 90000), 2)
    elif scenario == "structuring_burst":
        amount = round(rng.uniform(3000, 9500), 2)
    else:
        amount = round(rng.uniform(500, 8000), 2)
    country = rng.choices(list(COUNTRIES_RISK), weights=[10, 10, 10, 12, 12, 12, 12, 8, 8, 6, 8])[0]
    return {
        "amount": amount,
        "country": country,
        "risk": COUNTRIES_RISK[country],
        "beneficiary": f"{rng.choice(FIRST)} {rng.choice(LAST)}",
        "scenario": scenario,
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--pg-dsn", default="postgresql://aml:aml@postgres:5432/bank")
    ap.add_argument("--rate", type=float, default=3.0, help="evenements/seconde")
    ap.add_argument("--seed-clients", type=int, default=60)
    args = ap.parse_args()

    rng = random.Random(42)
    conn = psycopg2.connect(args.pg_dsn)
    conn.autocommit = False
    cur = conn.cursor()

    # seed complementaire de clients (simule la base clients du core banking)
    for i in range(args.seed_clients):
        cur.execute(
            """INSERT INTO clients (client_ref, full_name, email, phone, birth_date, country, risk_rating)
               VALUES (%s,%s,%s,%s,%s,%s,%s) ON CONFLICT (client_ref) DO NOTHING""",
            (
                f"CLI-{1000+i:04d}",
                f"{rng.choice(FIRST)} {rng.choice(LAST)}",
                f"client{i}@example.fr",
                f"+336{rng.randint(10000000,99999999)}",
                f"{rng.randint(1955,2003)}-{rng.randint(1,12):02d}-{rng.randint(1,28):02d}",
                rng.choice(["FR", "FR", "TN", "DZ", "MA"]),
                rng.choices(["LOW", "MEDIUM", "HIGH"], weights=[0.7, 0.2, 0.1])[0],
            ),
        )
    conn.commit()

    interval = 1.0 / args.rate
    n = 0
    t0 = time.time()
    while True:
        roll = rng.random()
        try:
            if roll < 0.45:
                # virement international (evenement metier critique pour l'AML)
                sc = aml_scenario(rng)
                cur.execute(
                    """INSERT INTO wire_transfers
                       (wire_ref, source_account, beneficiary, beneficiary_country,
                        amount, currency, corridor_risk, purpose)
                       VALUES (%s,%s,%s,%s,%s,'EUR',%s,%s)""",
                    (
                        f"WIR-{uuid.uuid4().hex[:12].upper()}",
                        rand_account_ref(cur),
                        sc["beneficiary"],
                        sc["country"],
                        sc["amount"],
                        sc["risk"],
                        rng.choice(PURPOSES),
                    ),
                )
            elif roll < 0.70:
                # mouvement de solde
                acc = rand_account_ref(cur)
                delta = round(rng.uniform(-5000, 5000), 2)
                cur.execute(
                    """UPDATE accounts SET balance = GREATEST(0, balance + %s),
                       updated_at = now() WHERE account_ref = %s""",
                    (delta, acc),
                )
            elif roll < 0.90:
                # mise a jour KYC / rating client
                cur.execute(
                    """UPDATE clients SET risk_rating = %s, updated_at = now()
                       WHERE client_ref = %s""",
                    (
                        rng.choices(["LOW", "MEDIUM", "HIGH"], weights=[0.75, 0.18, 0.07])[0],
                        rand_client_ref(cur),
                    ),
                )
            else:
                # creation d'un nouveau client (PII)
                i = 1000 + rng.randint(0, args.seed_clients + 500)
                cur.execute(
                    """INSERT INTO clients (client_ref, full_name, email, phone, birth_date, country, risk_rating)
                       VALUES (%s,%s,%s,%s,%s,%s,%s) ON CONFLICT (client_ref) DO NOTHING""",
                    (
                        f"CLI-{i:04d}",
                        f"{rng.choice(FIRST)} {rng.choice(LAST)}",
                        f"client{i}@example.fr",
                        f"+336{rng.randint(10000000,99999999)}",
                        f"{rng.randint(1955,2003)}-{rng.randint(1,12):02d}-{rng.randint(1,28):02d}",
                        rng.choice(["FR", "TN", "DZ", "MA"]),
                        "MEDIUM",
                    ),
                )
            conn.commit()
            n += 1
            if n % 500 == 0:
                print(f"[cdc-writer] {n} evenements, {n/(time.time()-t0):.1f}/s", flush=True)
        except Exception as e:  # noqa: BLE001
            conn.rollback()
            print(f"[cdc-writer] erreur: {e}", flush=True)
            time.sleep(2)
            conn = psycopg2.connect(args.pg_dsn)
            cur = conn.cursor()
        time.sleep(interval)


if __name__ == "__main__":
    main()
