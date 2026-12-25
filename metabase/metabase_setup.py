"""
Provisionne Metabase : setup admin, connexion Postgres `bank` (schema gold),
questions (cards) et dashboard « AML — Pilotage LCB-FT ».

Execute dans le conteneur aml-python apres le demarrage de Metabase.
Idempotent : peut etre relance sans effet de bord.
"""
import os
import sys
import time

import requests

MB = os.environ["MB_URL"].rstrip("/")
MB_USER = os.environ.get("MB_USER", "admin@aml.local")
MB_PASS = os.environ.get("MB_PASS", "admin")

PG = {
    "host": os.environ.get("PG_HOST", "postgres"),
    "port": int(os.environ.get("PG_PORT", "5432")),
    "dbname": os.environ.get("PG_DB", "bank"),
    "user": os.environ.get("PG_USER", "aml"),
    "password": os.environ.get("PG_PASS", "aml"),
}

session = requests.Session()


def wait_ready(timeout=300):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            r = session.get(f"{MB}/api/health", timeout=5)
            if r.ok:
                return True
        except requests.RequestException:
            pass
        time.sleep(5)
    return False


def setup():
    props = session.get(f"{MB}/api/session/properties", timeout=10).json()
    if not props.get("setup-token"):
        print("[mb] setup deja effectue")
        return
    r = session.post(f"{MB}/api/setup", json={
        "token": props["setup-token"],
        "user": {"first_name": "Admin", "last_name": "AML",
                 "email": MB_USER, "password": MB_PASS},
        "prefs": {"site_name": "AML Decision Platform",
                  "site_locale": "fr", "report_timezone": "UTC"},
    }, timeout=15)
    if r.status_code in (400, 403):
        print("[mb] setup refuse (deja initialise?) -> continuation")
        return
    r.raise_for_status()
    print("[mb] admin cree")


def login():
    r = session.post(f"{MB}/api/session",
                     json={"username": MB_USER, "password": MB_PASS}, timeout=10)
    r.raise_for_status()
    print("[mb] login ok")


def create_database():
    existing = find_database()
    if existing:
        print("[mb] database deja presente")
        return existing
    r = session.post(f"{MB}/api/database", json={
        "engine": "postgres",
        "name": "gold_pg",
        "details": {"host": PG["host"], "port": PG["port"], "dbname": PG["dbname"],
                    "user": PG["user"], "password": PG["password"],
                    "ssl": False, "schema-filters-type": "inclusion",
                    "schema-filters": ["gold", "public"]},
    }, timeout=15)
    if r.status_code == 400 and "already exists" in r.text.lower():
        print("[mb] database deja presente")
    else:
        r.raise_for_status()
        print("[mb] database gold_pg creee")
    return r.json().get("id") or find_database()


def find_database():
    for db in session.get(f"{MB}/api/database", timeout=10).json()["data"]:
        if db["name"] == "gold_pg":
            return db["id"]
    return None


def find_tables(db_id):
    # attendre la sync schema
    for _ in range(24):
        meta = session.get(f"{MB}/api/database/{db_id}/metadata",
                           params={"include_hidden": "false"}, timeout=15).json()
        tables = {t["name"]: t["id"] for t in meta.get("tables", [])}
        if "kpi_daily" in tables and "alerts" in tables:
            return tables
        time.sleep(5)
    return tables if tables else {}


def card_payload(name, table_id, display, viz=None):
    return {
        "name": name,
        "display": display,
        "dataset_query": {
            "type": "query",
            "database": DB_ID,
            "query": {"source-table": table_id},
        },
        "visualization_settings": viz or {},
    }


DB_ID = None


def make_cards(tables):
    cards = []
    specs = [
        ("TX par jour", "kpi_daily", "bar",
         {"graph.dimensions": ["day", "type"],
          "graph.metrics": ["count"],
          "stackable.stack_type": "stacked"}),
        ("Fraude vs legitime", "kpi_daily", "bar",
         {"graph.dimensions": ["day"],
          "graph.metrics": ["sum", "sum_2"],
          "series_settings": {}}),
        ("Virements par risque", "wire_daily", "bar",
         {"graph.dimensions": ["day", "corridor_risk"],
          "graph.metrics": ["sum"]}),
        ("Smurfing (<10k)", "wire_daily", "scalar",
         {"scalar.field": "sum"}),
        ("Top alertes AML", "alerts", "table", {}),
    ]
    for name, tbl, display, viz in specs:
        tid = tables.get(tbl)
        if not tid:
            print(f"[mb] table {tbl} absente, card '{name}' ignoree")
            continue
        payload = card_payload(name, tid, display, viz)
        r = session.post(f"{MB}/api/card", json=payload, timeout=15)
        if r.status_code in (200, 201):
            cid = r.json()["id"]
            print(f"[mb] card '{name}' creee (id={cid})")
            cards.append(cid)
        else:
            # card peut exister deja
            existing = session.get(f"{MB}/api/card", params={"f": f"name={name}"},
                                   timeout=10).json().get("data", [])
            if existing:
                cards.append(existing[0]["id"])
                print(f"[mb] card '{name}' deja existante")
            else:
                print(f"[mb] ERREUR card '{name}': {r.status_code} {r.text[:200]}")
    return cards


def make_dashboard(card_ids):
    r = session.post(f"{MB}/api/dashboard", json={
        "name": "AML — Pilotage LCB-FT",
        "parameters": [],
    }, timeout=15)
    if r.status_code in (200, 201):
        dash_id = r.json()["id"]
        print(f"[mb] dashboard cree (id={dash_id})")
    else:
        existing = session.get(f"{MB}/api/dashboard",
                               params={"f": "name=AML — Pilotage LCB-FT"},
                               timeout=10).json().get("data", [])
        if not existing:
            print(f"[mb] ERREUR dashboard: {r.status_code} {r.text[:200]}")
            return
        dash_id = existing[0]["id"]
        print(f"[mb] dashboard deja existant (id={dash_id})")

    dash = session.get(f"{MB}/api/dashboard/{dash_id}", timeout=10).json()
    existing_cards = {c["card_id"] for c in dash.get("dashcards", [])}
    todo = [cid for cid in card_ids if cid not in existing_cards]
    if todo:
        # Metabase >= 0.50 : PUT /dashboard/:id avec dashcards a id negatif
        # (les nouvelles cards sont creees, les existantes conservees).
        offset = len(dash.get("dashcards", []))
        dashcards = [
            {"id": -(i + 1), "card_id": cid,
             "row": (offset + i) // 2, "col": ((offset + i) % 2) * 12,
             "size_x": 12, "size_y": 6, "series": [],
             "parameter_mappings": [], "visualization_settings": {},
             "dashboard_tab_id": None}
            for i, cid in enumerate(todo)
        ]
        r = session.put(f"{MB}/api/dashboard/{dash_id}",
                        json={"dashcards": dashcards}, timeout=15)
        r.raise_for_status()
    print(f"[mb] dashboard pret: {MB}/dashboard/{dash_id}")


def main():
    if not wait_ready():
        print("[mb] metabase non joignable apres 5 min")
        sys.exit(1)
    setup()
    login()
    global DB_ID
    DB_ID = create_database()
    if not DB_ID:
        print("[mb] database introuvable")
        sys.exit(1)
    tables = find_tables(DB_ID)
    print(f"[mb] tables trouvees: {sorted(tables)}")
    cards = make_cards(tables)
    if cards:
        make_dashboard(cards)
    print("[mb] termine")


if __name__ == "__main__":
    main()
