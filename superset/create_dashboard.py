"""
Cree dans Superset : la connexion Postgres `gold_pg`, les datasets Gold
(kpi_daily, kpi_hourly, wire_daily, alerts) et un dashboard metier AML.

Execute dans le conteneur Superset apres `superset init`.
Chaque etape est defensive : un echec n'empeche pas le demarrage.
"""
import json
import os

DB_URI = os.getenv(
    "GOLD_PG_URI",
    f"postgresql://{os.getenv('DATABASE_USER','aml')}:{os.getenv('DATABASE_PASSWORD','aml')}"
    f"@{os.getenv('DATABASE_HOST','postgres')}:{os.getenv('DATABASE_PORT','5432')}"
    f"/{os.getenv('DATABASE_DB','bank')}",
)

DATASETS = {
    "kpi_daily": [
        ("tx_day", "BIGINT"), ("type", "STRING"), ("tx_count", "BIGINT"),
        ("total_amount", "FLOAT"), ("fraud_tx_count", "BIGINT"),
        ("fraud_amount", "FLOAT"), ("unique_senders", "BIGINT"), ("day", "BIGINT"),
    ],
    "kpi_hourly": [
        ("kpi_ts", "TIMESTAMP"), ("type", "STRING"), ("tx_count", "BIGINT"),
        ("total_amount", "FLOAT"), ("fraud_tx_count", "BIGINT"),
        ("fraud_amount", "FLOAT"), ("avg_amount", "FLOAT"),
    ],
    "wire_daily": [
        ("day", "DATE"), ("beneficiary_country", "STRING"),
        ("corridor_risk", "STRING"), ("wire_count", "BIGINT"),
        ("wire_total", "FLOAT"), ("smurfing_count", "BIGINT"),
        ("high_risk_count", "BIGINT"), ("max_wire", "FLOAT"),
    ],
    "alerts": [
        ("event_id", "STRING"), ("step", "BIGINT"), ("tx_ts", "TIMESTAMP"),
        ("type", "STRING"), ("nameOrig", "STRING"), ("nameDest", "STRING"),
        ("amount", "FLOAT"), ("fraud_probability", "FLOAT"),
        ("pred_label", "BIGINT"), ("label", "BIGINT"),
    ],
}

TYPE_MAP = {
    "BIGINT": "BIGINT", "FLOAT": "FLOAT", "STRING": "VARCHAR(255)",
    "TIMESTAMP": "TIMESTAMP", "DATE": "DATE",
}


def ensure_database(app):
    from superset import db
    from superset.models.core import Database

    database = db.session.query(Database).filter_by(database_name="gold_pg").first()
    if database is None:
        database = Database(database_name="gold_pg", sqlalchemy_uri=DB_URI,
                            expose_in_sqllab=True, allow_run_async=True)
        db.session.add(database)
        db.session.commit()
        print("[superset-init] database gold_pg cree")
    else:
        database.sqlalchemy_uri = DB_URI
        db.session.commit()
        print("[superset-init] database gold_pg existante, URI maj")
    return database


def ensure_dataset(app, database, table_name, cols):
    from superset import db
    from superset.connectors.sqla.models import SqlaTable, TableColumn, SqlMetric

    table = (db.session.query(SqlaTable)
             .filter_by(database_id=database.id, schema="gold",
                        table_name=table_name).first())
    if table is None:
        table = SqlaTable(table_name=table_name, schema="gold",
                          database_id=database.id)
        db.session.add(table)
        db.session.commit()

    existing = {c.column_name for c in table.columns}
    for name, typ in cols:
        if name not in existing:
            db.session.add(TableColumn(column_name=name, type=TYPE_MAP[typ],
                                       table_id=table.id))
    db.session.commit()
    print(f"[superset-init] dataset gold.{table_name} pret")
    return table


def ensure_slice(app, table, slice_name, viz_type, params, ds=None):
    from superset import db
    from superset.models.slice import Slice

    slc = db.session.query(Slice).filter_by(slice_name=slice_name).first()
    if slc is None:
        slc = Slice(slice_name=slice_name, viz_type=viz_type, datasource_type="table",
                    datasource_id=table.id if table else None,
                    params=json.dumps(params))
        db.session.add(slc)
        db.session.commit()
        print(f"[superset-init] chart '{slice_name}' cree")
    return slc


def ensure_dashboard(app, slices):
    from superset import db
    from superset.models.dashboard import Dashboard

    dash = db.session.query(Dashboard).filter_by(dashboard_title="AML — Pilotage LCB-FT").first()
    if dash is None:
        dash = Dashboard(dashboard_title="AML — Pilotage LCB-FT")
        db.session.add(dash)
        db.session.commit()

    for slc in slices:
        if slc not in dash.slices:
            dash.slices.append(slc)
    db.session.commit()
    print(f"[superset-init] dashboard 'AML — Pilotage LCB-FT' ({len(dash.slices)} charts)")
    return dash


def main():
    from superset.app import create_app
    app = create_app()
    with app.app_context():
        database = ensure_database(app)
        tables = {name: ensure_dataset(app, database, name, cols)
                  for name, cols in DATASETS.items()}

        slices = []

        # 1. Volume de transactions par jour
        slices.append(ensure_slice(
            app, tables["kpi_daily"], "TX par jour", "echarts_timeseries_bar",
            {"x_axis": "day", "metrics": [{"expressionType": "SIMPLE",
                                           "column": {"column_name": "tx_count"},
                                           "aggregate": "SUM", "label": "Transactions"}],
             "groupby": ["type"], "time_grain_sqla": "P1D"}))

        # 2. Montant fraude vs legitime
        slices.append(ensure_slice(
            app, tables["kpi_daily"], "Fraude vs legitime", "echarts_timeseries_bar",
            {"x_axis": "day",
             "metrics": [
                 {"expressionType": "SIMPLE", "column": {"column_name": "fraud_amount"},
                  "aggregate": "SUM", "label": "Fraud €"},
                 {"expressionType": "SIMPLE", "column": {"column_name": "total_amount"},
                  "aggregate": "SUM", "label": "Total €"}],
             "groupby": [], "time_grain_sqla": "P1D"}))

        # 3. Virements a risque par corridor
        slices.append(ensure_slice(
            app, tables["wire_daily"], "Virements risques", "echarts_timeseries_bar",
            {"x_axis": "day",
             "metrics": [{"expressionType": "SIMPLE",
                          "column": {"column_name": "wire_count"},
                          "aggregate": "SUM", "label": "Virements"}],
             "groupby": ["corridor_risk"], "time_grain_sqla": "P1D"}))

        # 4. Smurfing detecte
        slices.append(ensure_slice(
            app, tables["wire_daily"], "Smurfing (<10k)", "echarts_timeseries_bar",
            {"x_axis": "day",
             "metrics": [{"expressionType": "SIMPLE",
                          "column": {"column_name": "smurfing_count"},
                          "aggregate": "SUM", "label": "Suspects smurfing"}],
             "groupby": [], "time_grain_sqla": "P1D"}))

        # 5. Top alertes ML
        slices.append(ensure_slice(
            app, tables["alerts"], "Top alertes AML", "table",
            {"query_mode": "raw", "all_columns": ["tx_ts", "type", "nameOrig",
             "amount", "fraud_probability", "pred_label"],
             "order_by": "fraud_probability",
             "order_desc": True, "row_limit": 50}))

        ensure_dashboard(app, slices)
        print("[superset-init] OK")


if __name__ == "__main__":
    try:
        main()
    except Exception as e:  # noqa: BLE001
        import traceback
        traceback.print_exc()
        print(f"[superset-init] ERREUR: {e}")
