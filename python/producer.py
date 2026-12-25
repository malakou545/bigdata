"""
Producteur Kafka : rejoue le dataset PaySim (CSV) vers le topic `transactions`.

Usage :
  python producer.py --csv /data/paysim.csv --bootstrap kafka:29092 \
      --topic transactions --rate 2000 [--start-step 0] [--max-rows 0]

Chaque ligne CSV est publiee comme message JSON avec le schema PaySim :
  step, type, amount, nameOrig, oldbalanceOrg, newbalanceOrig,
  nameDest, oldbalanceDest, newbalanceDest, isFraud
"""
import argparse
import csv
import json
import sys
import time
import uuid

from confluent_kafka import Producer


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--csv", required=True)
    p.add_argument("--bootstrap", default="kafka:29092")
    p.add_argument("--topic", default="transactions")
    p.add_argument("--rate", type=float, default=2000.0, help="messages/seconde max")
    p.add_argument("--start-step", type=int, default=0)
    p.add_argument("--max-rows", type=int, default=0, help="0 = tout le fichier")
    p.add_argument("--delay", type=float, default=0.0, help="pause initiale (s)")
    args = p.parse_args()

    producer = Producer({
        "bootstrap.servers": ",".join(args.bootstrap.split(",")),
        "acks": 1,
        "linger.ms": 20,
        "batch.size": 65536,
        "compression.type": "gzip",
        "client.id": "paysim-producer",
    })

    sent = 0
    skipped = 0
    t0 = time.time()
    interval = 1.0 / args.rate if args.rate > 0 else 0.0

    with open(args.csv, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            step = int(row["step"])
            if step < args.start_step:
                skipped += 1
                continue
            if args.max_rows and sent >= args.max_rows:
                break

            payload = {
                "event_id": str(uuid.uuid4()),
                "ingested_at": int(time.time() * 1000),
                "source": "paysim-replay",
                "step": step,
                "type": row["type"],
                "amount": float(row["amount"]),
                "nameOrig": row["nameOrig"],
                "oldbalanceOrg": float(row["oldbalanceOrg"]),
                "newbalanceOrg": float(row.get("newbalanceOrig") or row.get("newbalanceOrg")),
                "nameDest": row["nameDest"],
                "oldbalanceDest": float(row["oldbalanceDest"]),
                "newbalanceDest": float(row["newbalanceDest"]),
                "isFraud": row["isFraud"].strip() in ("1", "true", "True"),
            }
            producer.produce(
                args.topic,
                key=row["nameOrig"].encode(),
                value=json.dumps(payload).encode("utf-8"),
            )
            sent += 1
            if sent % 500 == 0:
                producer.poll(0)
            if sent % 50000 == 0:
                remaining = producer.flush(30)
                if remaining:
                    print(f"[producer] attention: {remaining} messages non livrees", flush=True)
                elapsed = time.time() - t0
                print(f"[producer] {sent} msgs, {sent/elapsed:.0f} msg/s", flush=True)
            if args.delay:
                time.sleep(args.delay)

    producer.flush(60)
    print(f"[producer] termine: {sent} messages envoyes, {skipped} ignores", flush=True)


if __name__ == "__main__":
    sys.exit(main())
