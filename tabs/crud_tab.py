import os
import json
import uuid
from uuid import uuid4

from dash import html, dcc, dash_table, Input, Output, State, no_update
from dash.dependencies import ClientsideFunction
from dash.exceptions import PreventUpdate
from databricks import sql as dbsql

from config import (
    UC_CATALOG,
    UC_SCHEMA,
    TABLE_CONFIG,
    AUDIT_TABLE_FQN,
    _fqn,
)


SQL_HOST = "https://adb-7405618824047083.3.azuredatabricks.net"
SQL_PATH = "/sql/1.0/warehouses/d7ba52b9164e6a1f"
SQL_TOKEN = "dapi40875bbc774e0e520b704b4874ce7053-2"


def _require_sql_env():
    missing = []
    if not SQL_HOST:
        missing.append("DATABRICKS_SERVER_HOSTNAME")
    if not SQL_PATH:
        missing.append("DATABRICKS_HTTP_PATH")
    if not SQL_TOKEN:
        missing.append("DATABRICKS_TOKEN")
    if missing:
        raise RuntimeError(f"Missing SQL Warehouse env vars: {', '.join(missing)}")


def get_sql_connection():
    _require_sql_env()
    return dbsql.connect(
        server_hostname=SQL_HOST,
        http_path=SQL_PATH,
        access_token=SQL_TOKEN,
    )


def _execute(query: str, params: dict | list | tuple | None = None, fetch: bool = True):
    with get_sql_connection() as conn, conn.cursor() as cur:
        cur.execute(query, params or {})
        if not fetch:
            return None, None
        cols = [d[0] for d in cur.description] if cur.description else []
        rows = cur.fetchall() or []
        out = []
        for r in rows:
            obj = {}
            for i, c in enumerate(cols):
                obj[c] = r[i]
            out.append(obj)
        return cols, out


def _get_table_columns(table_fqn: str) -> list[str]:
    q = f"SELECT * FROM {table_fqn} LIMIT 0"
    cols, _ = _execute(q, fetch=True)
    return cols


def crud_read_table(table_name: str, limit=5000, columns=None, where=None):
    table_fqn = _fqn(table_name)
    cols = columns or _get_table_columns(table_fqn)
    if not cols:
        raise RuntimeError(f"Could not resolve columns for {table_fqn}")

    where = where or {}
    predicates = []
    params = {}

    for i, (k, v) in enumerate(where.items()):
        ph = f"p{i}"
        predicates.append(f"{k} = :{ph}")
        params[ph] = v

    where_sql = (" WHERE " + " AND ".join(predicates)) if predicates else ""
    limit_sql = f" LIMIT {int(limit)}" if limit else ""
    q = f"SELECT {', '.join(cols)} FROM {table_fqn}{where_sql}{limit_sql}"

    _, data = _execute(q, params, fetch=True)
    return cols, data


def crud_history_table(table_name: str):
    table_fqn = _fqn(table_name)
    q = f"DESCRIBE HISTORY {table_fqn}"
    cols, rows = _execute(q, fetch=True)
    return {"status": "SUCCESS", "history": rows, "columns": cols}


def crud_row_history(table_name: str, pk_col: str, pk_val: str | int, max_versions=20):
    table_fqn = _fqn(table_name)
    hist_q = f"DESCRIBE HISTORY {table_fqn}"
    _, hist = _execute(hist_q, fetch=True)

    versions = [h.get("version") for h in hist if "version" in h]
    versions = [v for v in versions if isinstance(v, int)]
    versions = versions[: int(max_versions)]

    timeline = []
    vers2op = {h.get("version"): h.get("operation") for h in hist if "version" in h}

    for v in versions:
        snap_q = f"SELECT * FROM {table_fqn} VERSION AS OF {v} WHERE {pk_col} = :pk LIMIT 1"
        _, rows = _execute(snap_q, params={"pk": pk_val}, fetch=True)
        if rows:
            timeline.append(
                {
                    "version": v,
                    "operation": vers2op.get(v),
                    "row": rows[0],
                }
            )
        else:
            timeline.append(
                {
                    "version": v,
                    "operation": vers2op.get(v),
                    "row": None,
                }
            )

    return {"status": "SUCCESS", "timeline": timeline}


def list_uc_tables(catalog: str = UC_CATALOG, schema: str = UC_SCHEMA) -> list[str]:
    q = f"SHOW TABLES IN `{catalog}`.`{schema}`"
    _, rows = _execute(q, fetch=True)
    out = []
    for r in rows or []:
        tname = r.get("tableName") or r.get("tablename") or r.get("TABLE_NAME")
        if tname:
            out.append(f"{catalog}.{schema}.{tname}")
    return out


def _insert_rows(table_fqn: str, rows: list[dict]) -> int:
    if not rows:
        return 0

    count = 0
    with get_sql_connection() as conn, conn.cursor() as cur:
        for r in rows:
            cols = list(r.keys())
            vals = [r[c] for c in cols]
            placeholders = ", ".join([f":v{i}" for i in range(len(vals))])
            params = {f"v{i}": v for i, v in enumerate(vals)}
            q = f"INSERT INTO {table_fqn} ({', '.join(cols)}) VALUES ({placeholders})"
            cur.execute(q, params)
            count += 1

    return count


def _update_rows(table_fqn: str, pk, rows: list[dict]) -> int:
    if not rows:
        return 0

    pk_cols = pk if isinstance(pk, list) else [pk]
    count = 0

    with get_sql_connection() as conn, conn.cursor() as cur:
        for r in rows:
            if any(k not in r for k in pk_cols):
                continue

            set_cols = [c for c in r.keys() if c not in pk_cols]
            if not set_cols:
                continue

            set_sql = ", ".join([f"{c} = :{c}" for c in set_cols])
            where_sql = " AND ".join([f"{k} = :pk_{k}" for k in pk_cols])

            params = {c: r.get(c) for c in set_cols}
            for k in pk_cols:
                params[f"pk_{k}"] = r.get(k)

            q = f"UPDATE {table_fqn} SET {set_sql} WHERE {where_sql}"
            cur.execute(q, params)
            count += 1

    return count


def _delete_rows(table_fqn: str, pk, pk_values: list) -> int:
    if not pk_values:
        return 0

    pk_cols = pk if isinstance(pk, list) else [pk]
    total = 0

    with get_sql_connection() as conn, conn.cursor() as cur:
        for row in pk_values:
            if isinstance(pk, list):
                where_sql = " AND ".join([f"{c} = :{c}" for c in pk_cols])
                params = {c: row[c] for c in pk_cols}
            else:
                where_sql = f"{pk} = :pk"
                params = {"pk": row}

            q = f"DELETE FROM {table_fqn} WHERE {where_sql}"
            cur.execute(q, params)
            total += 1

    return total


def _log_audit(action: str, table_fqn: str, details: dict):
    if not AUDIT_TABLE_FQN:
        return
    try:
        q = f"INSERT INTO {AUDIT_TABLE_FQN} (event_time, action, details) VALUES (current_timestamp(), :act, :det)"
        _execute(q, {"act": f"{action}:{table_fqn}", "det": json.dumps(details, ensure_ascii=False)}, fetch=False)
    except Exception:
        pass


def _current_table_version(table_fqn: str) -> int | None:
    try:
        _, hist = _execute(f"DESCRIBE HISTORY {table_fqn}", fetch=True)
        if hist and isinstance(hist[0].get("version"), int):
            return hist[0]["version"]
    except Exception:
        return None
    return None


def crud_apply_changes(table_name: str, pk: str, inserts, updates, deletes, versioning_mode="delta_audit"):
    table_fqn = _fqn(table_name)
    inserts = list(inserts or [])
    updates = list(updates or [])
    deletes = list(deletes or [])

    ins_count = _insert_rows(table_fqn, inserts)
    upd_count = _update_rows(table_fqn, pk, updates)
    del_count = _delete_rows(table_fqn, pk, deletes)

    _log_audit(
        "APPLY_CHANGES",
        table_fqn,
        {"pk": pk, "inserted": ins_count, "updated": upd_count, "deleted": del_count},
    )

    ver = _current_table_version(table_fqn)
    return {
        "status": "SUCCESS",
        "inserted": ins_count,
        "updated": upd_count,
        "deleted": del_count,
        "version": ver,
    }


def crud_revert(table_name: str, pk_col: str, pk_vals: list, version: int):
    table_fqn = _fqn(table_name)
    cols = _get_table_columns(table_fqn)
    if not cols:
        raise RuntimeError(f"Could not resolve columns for {table_fqn}")

    reverted = 0
    with get_sql_connection() as conn, conn.cursor() as cur:
        for val in pk_vals or []:
            snap_q = f"SELECT * FROM {table_fqn} VERSION AS OF {int(version)} WHERE {pk_col} = :pk LIMIT 1"
            cur.execute(snap_q, {"pk": val})
            snap = cur.fetchall()
            if not snap:
                continue

            row = snap[0]
            cur.execute(f"DELETE FROM {table_fqn} WHERE {pk_col} = :pk", {"pk": val})

            placeholders = ", ".join([f":c{i}" for i in range(len(cols))])
            params = {f"c{i}": row[i] for i in range(len(cols))}
            ins_q = f"INSERT INTO {table_fqn} ({', '.join(cols)}) VALUES ({placeholders})"
            cur.execute(ins_q, params)
            reverted += 1

    _log_audit("REVERT", table_fqn, {"pk": pk_col, "count": reverted, "to_version": version})
    ver = _current_table_version(table_fqn)
    return {"status": "SUCCESS", "reverted": reverted, "version": ver}


def crud_surface():
    return html.Div(
        className="surface",
        children=[
            html.Div("Admin — Tables (CRUD)", className="subtle"),
            html.Div(
                style={"display": "flex", "gap": "12px", "alignItems": "end", "flexWrap": "wrap"},
                children=[
                    html.Div(
                        [
                            html.Label("Table"),
                            dcc.Dropdown(
                                id="crud-table",
                                options=[],
                                placeholder="Select table",
                                clearable=False,
                                style={"minWidth": "280px"},
                            ),
                        ]
                    ),
                    html.Div(
                        [
                            html.Label("Versioning Mode"),
                            dcc.Dropdown(
                                id="crud-versioning",
                                options=[
                                    {"label": "Delta Audit (default)", "value": "delta_audit"},
                                    {"label": "SCD Type 2", "value": "scd2"},
                                ],
                                value="delta_audit",
                                clearable=False,
                                style={"minWidth": "220px"},
                            ),
                        ]
                    ),
                    html.Div(
                        [
                            html.Label("Revert Version"),
                            dcc.Input(
                                id="crud-revert-ver",
                                type="number",
                                placeholder="e.g. 17",
                                style={"minWidth": "120px"},
                            ),
                        ]
                    ),
                    html.Button("Refresh", id="crud-refresh", className="btn"),
                    html.Button("Add Row", id="crud-add", className="btn"),
                    html.Button("Delete Rows", id="crud-del", className="btn"),
                    html.Button("Save Changes", id="crud-save", className="btn btn-primary"),
                    html.Button("Copy Rows", id="crud-copy-row", n_clicks=0, className="btn"),
                    html.Button("Add Empty Rows", id="crud-add-empty", n_clicks=0, className="btn"),
                    dcc.Input(
                        id="crud-add-empty-count",
                        type="number",
                        placeholder="add no. of rows",
                        min=1,
                        value=1,
                        style={"width": "110px", "height": "30px", "fontSize": "12px", "marginLeft": "6px"},
                    ),
                    html.Button("Paste from Excel", id="crud-paste", className="btn"),
                    html.Button("History (table)", id="crud-history-table", className="btn"),
                    html.Button("History (row)", id="crud-history-row", className="btn"),
                    html.Button("Revert Selected to Version", id="crud-revert", className="btn"),
                    html.Div(id="crud-toast", className="status", style={"marginLeft": "12px"}),
                ],
            ),
            dash_table.DataTable(
                id="crud-grid",
                columns=[],
                data=[],
                page_size=15,
                sort_action="native",
                filter_action="native",
                sort_mode="multi",
                editable=True,
                row_selectable="multi",
                cell_selectable=True,
                style_table={"maxHeight": "65vh", "overflowX": "auto", "overflowY": "auto", "marginTop": "10px"},
                style_cell={"textAlign": "left", "fontSize": "13px", "padding": "6px 8px"},
                style_header={"fontWeight": "bold", "backgroundColor": "#f7f7f7"},
            ),
            html.Pre(
                id="crud-history-pre",
                style={"whiteSpace": "pre-wrap", "maxHeight": "30vh", "overflowY": "auto", "marginTop": "12px"},
            ),
            dcc.Store(id="crud-original"),
            dcc.Store(id="crud-schema"),
            dcc.Store(id="crud-config"),
            dcc.Store(id="crud-deletes"),
            dcc.Store(id="crud-clipboard"),
            dcc.Store(id="crud-history-data"),
            dcc.Store(id="crud-row-history"),
        ],
    )


def register_crud_callbacks(app):
    @app.callback(
        Output("crud-table", "options"),
        Output("crud-toast", "children", allow_duplicate=True),
        Input("tabs", "value"),
        Input("crud-refresh", "n_clicks"),
        prevent_initial_call=True,
    )
    def refresh_table_list(active_tab, _n_clicks):
        if active_tab != "view_edit_tables_tab":
            raise PreventUpdate
        try:
            fqns = list_uc_tables(UC_CATALOG, UC_SCHEMA)
            options = [{"label": t.split(".")[-1], "value": t} for t in fqns]
            if not options:
                return [], "No tables found in the configured catalog/schema."
            return options, f"Loaded {len(options)} tables from {UC_CATALOG}.{UC_SCHEMA}"
        except Exception as e:
            return [], f"Table list error: {e}"

    @app.callback(
        Output("crud-grid", "columns"),
        Output("crud-grid", "data"),
        Output("crud-original", "data"),
        Output("crud-schema", "data"),
        Output("crud-config", "data"),
        Output("crud-toast", "children", allow_duplicate=True),
        Input("crud-table", "value"),
        Input("crud-refresh", "n_clicks"),
        prevent_initial_call=True,
    )
    def crud_load_table(table_name, _n_refresh):
        if not table_name:
            return [], [], None, None, None, "Select a table."

        short = table_name.split(".")[-1]
        cfg = TABLE_CONFIG.get(short, {"pk": None, "editable_cols": []})

        try:
            cols, data = crud_read_table(table_name, limit=5000)

            for r in data:
                if isinstance(r, dict):
                    r["_row_id"] = str(uuid.uuid4())

            pk = cfg.get("pk")

            if cfg.get("editable_cols") == "ALL":
                if isinstance(pk, list):
                    editable_cols = [c for c in cols if c not in pk]
                else:
                    editable_cols = [c for c in cols if c != pk]
            elif not cfg.get("pk") and "id" in cols:
                cfg["pk"] = "id"
                cfg["editable_cols"] = [c for c in cols if c != "id"]
                editable_cols = cfg["editable_cols"]
                pk = cfg["pk"]
            else:
                editable_cols = cfg.get("editable_cols", [])

            cfg_resolved = {"pk": pk, "editable_cols": editable_cols}

            if not pk:
                cfg_resolved["editable_cols"] = []
                pk_msg = " (read-only: no PK configured)"
            elif isinstance(pk, list):
                missing = [c for c in pk if c not in cols]
                if missing:
                    cfg_resolved["editable_cols"] = []
                    pk_msg = f" (read-only: PK columns missing {missing})"
                else:
                    pk_msg = f" (pk={', '.join(pk)})"
            else:
                if pk not in cols:
                    cfg_resolved["editable_cols"] = []
                    pk_msg = f" (read-only: PK '{pk}' not found)"
                else:
                    pk_msg = f" (pk={pk})"

            pk_set = set(pk if isinstance(pk, list) else ([pk] if pk else []))
            col_specs = [
                {
                    "name": c,
                    "id": c,
                    "editable": (c in cfg_resolved["editable_cols"]) or (c in pk_set),
                }
                for c in cols
            ]

            return (
                col_specs,
                data,
                data,
                cols,
                cfg_resolved,
                f"Loaded {table_name}{pk_msg}. Rows: {len(data)}",
            )

        except Exception as e:
            return [], [], None, None, None, f"Load error: {e}"

    @app.callback(
        Output("crud-grid", "data", allow_duplicate=True),
        Output("crud-toast", "children", allow_duplicate=True),
        Input("crud-add", "n_clicks"),
        State("crud-grid", "data"),
        State("crud-schema", "data"),
        State("crud-config", "data"),
        prevent_initial_call=True,
    )
    def crud_add_row(_n, data, cols, cfg):
        data = list(data or [])
        cols = cols or []
        cfg = cfg or {"pk": None, "editable_cols": []}

        new_row = {c: None for c in cols}
        new_row["_row_id"] = uuid4().hex
        new_row["_new"] = True

        if cfg.get("pk") == "id":
            new_row["id"] = uuid4().hex

        data.insert(0, new_row)
        return data, "Row added (not saved yet)."

    @app.callback(
        Output("crud-grid", "data", allow_duplicate=True),
        Output("crud-deletes", "data"),
        Output("crud-toast", "children", allow_duplicate=True),
        Input("crud-del", "n_clicks"),
        State("crud-grid", "data"),
        State("crud-grid", "selected_rows"),
        State("crud-config", "data"),
        State("crud-deletes", "data"),
        prevent_initial_call=True,
    )
    def crud_delete_rows(_n, data, selected_rows, cfg, pending_deletes):
        if not data or not selected_rows:
            return no_update, no_update, "Select row(s) to delete."

        cfg = cfg or {"pk": None}
        pk = cfg.get("pk")
        if not pk:
            return no_update, no_update, "This table is read-only (no PK)."

        pending = set(pending_deletes or [])
        keep = []

        for i, row in enumerate(data):
            if i in selected_rows:
                if isinstance(pk, list):
                    if all(k in row and row[k] is not None for k in pk):
                        pending.add(tuple({k: row[k] for k in pk}.items()))
                else:
                    if pk in row and row[pk] is not None:
                        pending.add(row[pk])
            else:
                keep.append(row)

        if isinstance(pk, list):
            pending = [dict(x) if isinstance(x, tuple) else x for x in pending]

        return keep, list(pending), f"Marked {len(selected_rows)} row(s) for deletion (not saved yet)."

    @app.callback(
        Output("crud-toast", "children", allow_duplicate=True),
        Output("crud-original", "data", allow_duplicate=True),
        Input("crud-save", "n_clicks"),
        State("crud-table", "value"),
        State("crud-grid", "data"),
        State("crud-original", "data"),
        State("crud-config", "data"),
        State("crud-schema", "data"),
        State("crud-deletes", "data"),
        State("crud-versioning", "value"),
        prevent_initial_call=True,
    )
    def crud_save_changes(_n, table_name, current, original, cfg, cols, pending_deletes, versioning_mode):
        if not table_name:
            return "Select a table first.", no_update

        cfg = cfg or {"pk": None, "editable_cols": []}
        pk = cfg.get("pk")
        editable_cols = list(cfg.get("editable_cols") or [])
        cols = list(cols or [])

        if not pk:
            return "This table is read-only (missing PK).", no_update

        current = list(current or [])
        original = list(original or [])
        pk_cols = pk if isinstance(pk, list) else [pk]

        def _pk_dict(row):
            return {k: row.get(k) for k in pk_cols}

        def _same_pk(a, b):
            return all((a.get(k) == b.get(k)) for k in pk_cols)

        def _row_key(r):
            return r.get("_row_id") or ("PK:" + str(tuple(r.get(k) for k in pk_cols)))

        orig_by_rowid = {_row_key(r): r for r in original}
        curr_by_rowid = {_row_key(r): r for r in current}

        orig_keys = set(orig_by_rowid.keys())
        curr_keys = set(curr_by_rowid.keys())

        inserts, updates = [], []
        deletes = set(pending_deletes or [])

        for key in (curr_keys - orig_keys):
            now = curr_by_rowid[key]
            if any(now.get(k) in (None, "", []) for k in pk_cols):
                return f"Insert aborted: missing PK value(s) {pk_cols} in a new row.", no_update
            ins = {c: now.get(c) for c in cols if c in now}
            inserts.append(ins)

        for key in (curr_keys & orig_keys):
            before = orig_by_rowid[key]
            after = curr_by_rowid[key]

            pk_changed = not _same_pk(_pk_dict(before), _pk_dict(after))
            candidate_cols = set(editable_cols) | set(pk_cols)
            changed = any(before.get(c) != after.get(c) for c in candidate_cols)

            if not changed:
                continue

            if pk_changed:
                old_pk = _pk_dict(before)
                if len(pk_cols) == 1:
                    deletes.add(before.get(pk_cols[0]))
                else:
                    deletes.add(tuple(old_pk.items()))

                ins = {c: after.get(c) for c in cols if c in after}
                inserts.append(ins)
            else:
                update_cols = set([*pk_cols, *editable_cols])
                upd = {c: after.get(c) for c in update_cols if c in after}
                updates.append(upd)

        removed_keys = orig_keys - curr_keys
        for key in removed_keys:
            row = orig_by_rowid[key]
            if len(pk_cols) == 1:
                deletes.add(row.get(pk_cols[0]))
            else:
                deletes.add(tuple({k: row.get(k) for k in pk_cols}.items()))

        if len(pk_cols) == 1:
            deletes_payload = [d for d in deletes if not isinstance(d, tuple)]
        else:
            deletes_payload = []
            for d in deletes:
                if isinstance(d, dict):
                    deletes_payload.append(d)
                elif isinstance(d, tuple):
                    deletes_payload.append(dict(d))

        try:
            res = crud_apply_changes(
                table_name,
                pk,
                inserts,
                updates,
                deletes_payload,
                versioning_mode=versioning_mode or "delta_audit",
            )
            msg = (
                f"Saved — inserts: {res.get('inserted', 0)}, "
                f"updates: {res.get('updated', 0)}, "
                f"deletes: {res.get('deleted', 0)}, "
                f"version: {res.get('version')}"
            )
        except Exception as e:
            return f"Save error: {e}", no_update

        try:
            _, fresh = crud_read_table(table_name, limit=5000)
            for r in fresh:
                if isinstance(r, dict):
                    r["_row_id"] = str(uuid.uuid4())
        except Exception:
            fresh = current

        return msg, fresh

    @app.callback(
        Output("crud-grid", "style_data_conditional"),
        Input("crud-schema", "data"),
        prevent_initial_call=True,
    )
    def style_edited_cells(schema_cols):
        schema_cols = list(schema_cols or [])
        styles = []

        styles.append(
            {
                "if": {"filter_query": "{_new} = true"},
                "fontStyle": "italic",
                "backgroundColor": "#F3E8FD",
            }
        )

        for c in schema_cols:
            styles.append(
                {
                    "if": {
                        "filter_query": "{_edited} = true && {_edited_columns} contains '" + c + "'",
                        "column_id": c,
                    },
                    "fontStyle": "italic",
                    "backgroundColor": "#F3E8FD",
                }
            )

        return styles

    @app.callback(
        Output("crud-grid", "data", allow_duplicate=True),
        Input("crud-copy-row", "n_clicks"),
        State("crud-grid", "data"),
        State("crud-grid", "selected_rows"),
        prevent_initial_call=True,
    )
    def copy_rows(n, rows, selected):
        if not rows or not selected:
            raise PreventUpdate

        new_rows = rows.copy()

        for i in selected:
            new_row = rows[i].copy()
            new_row["_row_id"] = str(uuid.uuid4())
            new_row["_new"] = True
            new_rows.insert(0, new_row)

        return new_rows

    @app.callback(
        Output("crud-grid", "data", allow_duplicate=True),
        Input("crud-add-empty", "n_clicks"),
        State("crud-grid", "data"),
        State("crud-schema", "data"),
        State("crud-add-empty-count", "value"),
        State("crud-config", "data"),
        prevent_initial_call=True,
    )
    def add_empty_rows(n, rows, schema_cols, count, cfg):
        if not n:
            raise PreventUpdate

        rows = list(rows or [])
        schema_cols = list(schema_cols or [])
        cfg = cfg or {}
        pk = cfg.get("pk")

        if not schema_cols:
            raise PreventUpdate

        count = int(count or 1)

        for _ in range(max(1, count)):
            empty = {c: "" for c in schema_cols}
            empty["_row_id"] = uuid4().hex
            empty["_new"] = True

            if pk == "id" and "id" in schema_cols:
                empty["id"] = uuid4().hex

            rows.insert(0, empty)

        return rows

    @app.callback(
        Output("crud-grid", "data", allow_duplicate=True),
        Output("crud-toast", "children", allow_duplicate=True),
        Input("crud-clipboard", "data"),
        State("crud-grid", "data"),
        State("crud-schema", "data"),
        State("crud-config", "data"),
        prevent_initial_call=True,
    )
    def apply_pasted_rows(payload, current, schema_cols, cfg):
        if not payload:
            raise PreventUpdate

        err = payload.get("error")
        pasted = payload.get("rows") or []
        if err:
            return no_update, f"Paste error: {err}"
        if not pasted:
            return no_update, "Nothing to paste."

        current = list(current or [])
        schema_cols = list(schema_cols or [])
        cfg = cfg or {}
        pk = cfg.get("pk")

        allowed = set(schema_cols) | {"_row_id", "_new"}
        cleaned = []

        for r in pasted:
            row = {k: v for k, v in r.items() if k in allowed}
            row["_row_id"] = uuid4().hex
            row["_new"] = True

            if pk == "id" and "id" in schema_cols and not row.get("id"):
                row["id"] = uuid4().hex

            cleaned.append(row)

        new_data = cleaned + current
        return new_data, f"Pasted {len(cleaned)} row(s) from clipboard (not saved yet)."

    @app.callback(
        Output("crud-grid", "data", allow_duplicate=True),
        Input("crud-grid", "data_timestamp"),
        State("crud-grid", "data"),
        State("crud-original", "data"),
        prevent_initial_call=True,
    )
    def track_cell_edits(ts, rows, original):
        if not rows or not original:
            raise PreventUpdate

        orig_by_key = {}
        for i, r in enumerate(original):
            key = r.get("_row_id", i)
            orig_by_key[key] = r

        changed_any = False
        new_rows = list(rows)

        for i, row in enumerate(rows):
            key = row.get("_row_id", i)
            orig = orig_by_key.get(key)
            if not orig:
                continue

            edited_cols = []
            for col in list(row.keys()):
                if col.startswith("_"):
                    continue
                if orig.get(col) != row.get(col):
                    edited_cols.append(col)

            if edited_cols:
                changed_any = True
                updated = dict(row)
                updated["_edited"] = True

                prev = set((updated.get("_edited_columns") or "").split(",")) if updated.get("_edited_columns") else set()
                merged = [c for c in sorted(prev.union(edited_cols)) if c]
                updated["_edited_columns"] = ",".join(merged)

                new_rows[i] = updated

        if not changed_any:
            raise PreventUpdate

        return new_rows

    @app.callback(
        Output("crud-history-data", "data"),
        Output("crud-history-pre", "children"),
        Output("crud-toast", "children", allow_duplicate=True),
        Input("crud-history-table", "n_clicks"),
        State("crud-table", "value"),
        prevent_initial_call=True,
    )
    def on_history_table(_n, table_name):
        if not table_name:
            return None, no_update, "Select a table."
        try:
            out = crud_history_table(table_name)
            if out.get("status") != "SUCCESS":
                return None, "", f"History error: {out.get('error')}"
            hist = out.get("history", [])
            preview = json.dumps(hist[:10], indent=2, default=str)
            return out, preview, f"History loaded — {len(hist)} entries."
        except Exception as e:
            return None, "", f"History error: {e}"

    @app.callback(
        Output("crud-row-history", "data"),
        Output("crud-history-pre", "children", allow_duplicate=True),
        Output("crud-toast", "children", allow_duplicate=True),
        Input("crud-history-row", "n_clicks"),
        State("crud-grid", "selected_rows"),
        State("crud-grid", "data"),
        State("crud-config", "data"),
        State("crud-table", "value"),
        prevent_initial_call=True,
    )
    def on_history_row(_n, sel_rows, data, cfg, table_name):
        if not table_name:
            return None, no_update, "Select a table."
        if not sel_rows:
            return None, no_update, "Select a row to view history."

        idx = sel_rows[0]
        row = (data or [])[idx]
        pk_col = (cfg or {}).get("pk")

        if not pk_col or isinstance(pk_col, list) or pk_col not in row:
            return None, no_update, "This row-history action currently supports only single-column PK tables."

        try:
            out = crud_row_history(table_name, pk_col, row[pk_col], max_versions=20)
            if out.get("status") != "SUCCESS":
                return None, "", f"Row history error: {out.get('error')}"
            preview = json.dumps(out.get("timeline", []), indent=2, default=str)
            return out, preview, f"Row history loaded for {pk_col}={row[pk_col]}"
        except Exception as e:
            return None, "", f"Row history error: {e}"

    @app.callback(
        Output("crud-toast", "children", allow_duplicate=True),
        Input("crud-revert", "n_clicks"),
        State("crud-revert-ver", "value"),
        State("crud-grid", "selected_rows"),
        State("crud-grid", "data"),
        State("crud-config", "data"),
        State("crud-table", "value"),
        prevent_initial_call=True,
    )
    def on_revert(_n, revert_ver, sel_rows, data, cfg, table_name):
        if not table_name:
            return "Select a table."
        if revert_ver is None:
            return "Enter a target version to revert to."
        if not sel_rows:
            return "Select at least one row to revert."

        pk = (cfg or {}).get("pk")
        if not pk or isinstance(pk, list):
            return "Revert currently supports only single-column PK tables."

        rows = data or []
        pk_vals = []
        for i in sel_rows:
            if i < len(rows) and pk in rows[i]:
                pk_vals.append(rows[i][pk])

        try:
            res = crud_revert(table_name, pk, pk_vals, int(revert_ver))
            return f"Reverted {res.get('reverted', 0)} row(s) to version {revert_ver}. Current version: {res.get('version')}"
        except Exception as e:
            return f"Revert error: {e}"

    app.clientside_callback(
        ClientsideFunction(namespace="utils", function_name="focusAddEmptyCount"),
        Output("crud-toast", "children", allow_duplicate=True),
        Input("crud-add-empty", "n_clicks"),
        prevent_initial_call=True,
    )

    app.clientside_callback(
        ClientsideFunction(namespace="utils", function_name="pasteFromClipboard"),
        Output("crud-clipboard", "data"),
        Input("crud-paste", "n_clicks"),
        State("crud-schema", "data"),
        prevent_initial_call=True,
    )