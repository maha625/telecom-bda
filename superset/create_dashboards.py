"""Crée (ou met à jour) puis exporte les dashboards Commercial et ML via l'API Superset.

Exécuté dans le conteneur Superset par run_all.py. Relançable sans créer de doublons.
"""
import argparse
import json
import sys

import requests

COUNT = "count"


def metric(column, agg="SUM", label=None):
    return {"expressionType": "SIMPLE", "column": {"column_name": column},
            "aggregate": agg, "label": label or column}


def big_number(column, agg="SUM", fmt="SMART_NUMBER"):
    m = metric(column, agg)
    return "big_number_total", {"metric": m, "y_axis_format": fmt}, {"metrics": [m]}


def pie(dimension, column):
    m = metric(column)
    return ("pie", {"groupby": [dimension], "metric": m, "show_labels": True, "label_type": "key_percent"},
            {"columns": [dimension], "metrics": [m]})


def bar(x, column, series=None, agg="SUM", stack=False):
    m = metric(column, agg)
    group = [series] if series else []
    params = {"x_axis": x, "metrics": [m], "groupby": group, "show_legend": bool(series),
              "x_axis_sort_asc": True}
    if stack:
        params["stack"] = "Stack"
    return "echarts_timeseries_bar", params, {"columns": [x] + group, "metrics": [m]}


def table(columns, sort_by, limit=20, descending=True):
    params = {"query_mode": "raw", "all_columns": columns, "row_limit": limit,
              "order_by_cols": [json.dumps([sort_by, not descending])]}
    return "table", params, {"columns": columns, "metrics": [],
                             "orderby": [[sort_by, not descending]], "row_limit": limit}


# (titre, table, (viz, params, requête), largeur sur 12)
DASHBOARDS = {
    ("Dashboard Commercial", "telecom-commercial"): [
        ("Revenu total (MAD)", "mart_revenue_by_zone", big_number("revenue_mad"), 4),
        ("Revenu par zone (MAD)", "mart_revenue_by_zone", bar("zone_name", "revenue_mad"), 4),
        ("Revenu par service", "mart_revenue_by_zone", pie("call_type", "revenue_mad"), 4),
        ("Abonnements par type de contrat", "mart_subscriptions", pie("contract_type", "nb_clients"), 4),
        ("Taux de churn observé par contrat", "mart_subscriptions", bar("contract_type", "churn_rate"), 8),
        ("Top 20 clients par revenu", "top_clients",
         table(["msisdn", "nb_calls", "total_data_mb", "revenue_mad"], "revenue_mad"), 12),
    ],
    ("Dashboard ML - Churn", "telecom-ml"): [
        ("Clients scorés", "mart_churn_distribution", big_number("nb_clients"), 4),
        ("Répartition par niveau de risque", "mart_churn_distribution", pie("risk_level", "nb_clients"), 8),
        ("Distribution des scores de churn", "mart_churn_distribution",
         bar("score_bucket", "nb_clients", "risk_level", stack=True), 12),
        ("Performance des modèles", "mart_model_metrics", bar("metric", "value", "model_name", "MAX"), 8),
        ("Matrice de confusion (modèle retenu)", "mart_confusion",
         table(["reel", "predit", "nb_clients"], "nb_clients"), 4),
        ("Clients à risque élevé", "mart_clients_at_risk",
         table(["msisdn", "churn_score", "contract_type", "tenure_months", "monthly_calls", "nb_complaints"],
               "churn_score"), 12),
    ],
}


class Api:
    def __init__(self, url, user, password):
        self.url = url.rstrip("/")
        self.s = requests.Session()
        r = self.s.post(f"{self.url}/api/v1/security/login", json={
            "username": user, "password": password, "provider": "db", "refresh": True}, timeout=60)
        r.raise_for_status()
        self.s.headers["Authorization"] = "Bearer " + r.json()["access_token"]
        token = self.call("GET", "security/csrf_token/")["result"]
        self.s.headers.update({"X-CSRFToken": token, "Referer": self.url})

    def call(self, method, path, **kw):
        r = self.s.request(method, f"{self.url}/api/v1/{path}", timeout=600, **kw)
        if not r.ok:
            raise RuntimeError(f"{method} {path} -> {r.status_code} : {r.text[:600]}")
        return r.json() if "json" in r.headers.get("content-type", "") else r.content

    def find(self, resource, column, value):
        q = f"(filters:!((col:{column},opr:eq,value:'{value}')))"
        ids = self.call("GET", f"{resource}/", params={"q": q})["ids"]
        return ids[0] if ids else None

    def upsert(self, resource, column, value, payload):
        found = self.find(resource, column, value)
        if found:
            payload = {k: v for k, v in payload.items() if k not in ("database", "schema", "table_name")}
            if payload:
                self.call("PUT", f"{resource}/{found}", json=payload)
            return found
        return self.call("POST", f"{resource}/", json=payload)["id"]


def layout(title, charts):
    pos = {"DASHBOARD_VERSION_KEY": "v2",
           "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
           "GRID_ID": {"type": "GRID", "id": "GRID_ID", "parents": ["ROOT_ID"], "children": []},
           "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": title}}}
    row, used, rows = None, 12, 0
    for chart_id, name, width in charts:
        if used + width > 12:
            rows, used = rows + 1, 0
            row = f"ROW-{rows}"
            pos[row] = {"type": "ROW", "id": row, "children": [], "parents": ["ROOT_ID", "GRID_ID"],
                        "meta": {"background": "BACKGROUND_TRANSPARENT"}}
            pos["GRID_ID"]["children"].append(row)
        key = f"CHART-{chart_id}"
        pos[key] = {"type": "CHART", "id": key, "children": [], "parents": ["ROOT_ID", "GRID_ID", row],
                    "meta": {"chartId": chart_id, "width": width, "height": 50, "sliceName": name}}
        pos[row]["children"].append(key)
        used += width
    return pos


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--url", default="http://localhost:8088")
    p.add_argument("--user", default="admin")
    p.add_argument("--password", default="admin")
    p.add_argument("--db-name", default="TelecomBDA Hive")
    p.add_argument("--db-uri", default="hive://hive@hive-server:10000/telecom")
    p.add_argument("--schema", default="telecom")
    p.add_argument("--export", default="/tmp/dashboards_p2.zip")
    args = p.parse_args()

    api = Api(args.url, args.user, args.password)
    # La connexion existante (créée par run_all.py) est réutilisée sans modification.
    db = api.find("database", "database_name", args.db_name) or api.call(
        "POST", "database/", json={"database_name": args.db_name, "sqlalchemy_uri": args.db_uri})["id"]
    datasets, errors, dashboard_ids = {}, [], []

    for (title, slug), charts in DASHBOARDS.items():
        dash = api.upsert("dashboard", "slug", slug,
                          {"dashboard_title": title, "slug": slug, "published": True})
        placed = []
        for name, tbl, (viz, params, query), width in charts:
            if tbl not in datasets:
                datasets[tbl] = api.upsert("dataset", "table_name", tbl,
                                           {"database": db, "schema": args.schema, "table_name": tbl})
            ds = {"id": datasets[tbl], "type": "table"}
            query = {"filters": [], "extras": {}, "row_limit": 1000, **query}
            form = {"viz_type": viz, "datasource": f"{ds['id']}__table", **params}
            context = {"datasource": ds, "queries": [query], "form_data": form,
                       "result_format": "json", "result_type": "full", "force": True}
            chart = api.upsert("chart", "slice_name", name, {
                "slice_name": name, "viz_type": viz, "datasource_id": ds["id"],
                "datasource_type": "table", "params": json.dumps(form),
                "query_context": json.dumps(context), "dashboards": [dash]})
            placed.append((chart, name, width))
            try:   # vérification : chaque graphique doit renvoyer des données
                rows = api.call("POST", "chart/data", json=context)["result"][0]["rowcount"]
                print(f"[{'OK' if rows else 'VIDE'}] {title} / {name} : {rows} ligne(s)")
                if not rows:
                    errors.append(name)
            except Exception as exc:
                print(f"[ECHEC] {title} / {name} : {exc}")
                errors.append(name)
        api.call("PUT", f"dashboard/{dash}", json={"position_json": json.dumps(layout(title, placed))})
        dashboard_ids.append(dash)

    content = api.call("GET", "dashboard/export/",
                       params={"q": "!(" + ",".join(map(str, dashboard_ids)) + ")"})
    with open(args.export, "wb") as f:
        f.write(content)
    print(f"Export : {args.export}")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
