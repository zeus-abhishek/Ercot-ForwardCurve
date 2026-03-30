import json
import math
import dash_bootstrap_components as dbc
from databricks import sql
from dash import html, dash_table, dcc, Input, Output, State, ctx, no_update
from dash.exceptions import PreventUpdate


# ==============================
# HARD-CODED CONFIG (TEMP)
# ==============================
DATABRICKS_TOKEN = "dapi40875bbc774e0e520b704b4874ce7053-2"
SQL_SERVER_HOSTNAME = "adb-1883699785453254.14.azuredatabricks.net"
SQL_HTTP_PATH = "/sql/protocolv1/o/1883699785453254/0913-011503-9iotf0fj"

CONTRACT_TABLE_NAME = "main.default.contract"
COMMITMENT_TABLE_NAME = "main.default.commitment"
PRICING_PHYSICAL_TABLE_NAME = "main.default.pricing_cc_physical"
PRICING_FINANCIAL_TABLE_NAME = "main.default.pricing_cc_financial"


# ==============================
# DB CONNECTION
# ==============================
def _get_sql_connection():
    return sql.connect(
        server_hostname=SQL_SERVER_HOSTNAME,
        http_path=SQL_HTTP_PATH,
        access_token=DATABRICKS_TOKEN,
    )


# ==============================
# HELPERS
# ==============================
def _normalize_rows(columns, rows):
    data = []
    for row in rows:
        record = {}
        for idx, col in enumerate(columns):
            val = row[idx]

            if val is None:
                record[col] = None
            elif isinstance(val, (dict, list)):
                record[col] = json.dumps(val)
            else:
                record[col] = val

        data.append(record)

    return data


def _run_query(query):
    connection = _get_sql_connection()
    cursor = connection.cursor()

    cursor.execute(query)
    rows = cursor.fetchall()
    columns = [desc[0] for desc in cursor.description]

    cursor.close()
    connection.close()

    return columns, _normalize_rows(columns, rows)


def _execute_query(query):
    connection = _get_sql_connection()
    cursor = connection.cursor()
    cursor.execute(query)
    cursor.close()
    connection.close()


def _quote_sql_value(val):
    if val is None:
        return "NULL"

    if isinstance(val, bool):
        return "TRUE" if val else "FALSE"

    if isinstance(val, (int, float)) and not isinstance(val, bool):
        if isinstance(val, float) and (math.isnan(val) or math.isinf(val)):
            return "NULL"
        return str(val)

    escaped = str(val).replace("'", "''")
    return f"'{escaped}'"


def _clean_row_for_sql(row, columns):
    cleaned = {}
    for col in columns:
        val = row.get(col)
        if val == "" or (isinstance(val, float) and math.isnan(val)):
            cleaned[col] = None
        else:
            cleaned[col] = val
    return cleaned


def _rows_equal(row1, row2, columns):
    r1 = _clean_row_for_sql(row1, columns)
    r2 = _clean_row_for_sql(row2, columns)
    for col in columns:
        if r1.get(col) != r2.get(col):
            return False
    return True


def _build_insert_query(table_name, row, columns):
    cleaned = _clean_row_for_sql(row, columns)
    col_names = ", ".join(columns)
    values = ", ".join(_quote_sql_value(cleaned.get(col)) for col in columns)
    return f"INSERT INTO {table_name} ({col_names}) VALUES ({values})"


def _build_update_query_single_pk(table_name, row, columns, pk_col):
    cleaned = _clean_row_for_sql(row, columns)
    pk_val = cleaned.get(pk_col)

    if pk_val is None:
        raise ValueError(f"{pk_col} cannot be NULL for update")

    set_parts = []
    for col in columns:
        if col == pk_col:
            continue
        set_parts.append(f"{col} = {_quote_sql_value(cleaned.get(col))}")

    return f"""
        UPDATE {table_name}
        SET {", ".join(set_parts)}
        WHERE {pk_col} = {_quote_sql_value(pk_val)}
    """


def _build_delete_query_single_pk(table_name, pk_val, pk_col):
    if pk_val is None:
        raise ValueError(f"{pk_col} cannot be NULL for delete")

    return f"""
        DELETE FROM {table_name}
        WHERE {pk_col} = {_quote_sql_value(pk_val)}
    """


def _build_update_query_composite_pk(table_name, row, columns, pk_cols):
    cleaned = _clean_row_for_sql(row, columns)

    for pk in pk_cols:
        if cleaned.get(pk) is None:
            raise ValueError(f"{pk} cannot be NULL for update")

    set_parts = []
    for col in columns:
        if col in pk_cols:
            continue
        set_parts.append(f"{col} = {_quote_sql_value(cleaned.get(col))}")

    where_clause = " AND ".join(
        [f"{pk} = {_quote_sql_value(cleaned.get(pk))}" for pk in pk_cols]
    )

    return f"""
        UPDATE {table_name}
        SET {", ".join(set_parts)}
        WHERE {where_clause}
    """


def _build_delete_query_composite_pk(table_name, pk_values, pk_cols):
    for pk in pk_cols:
        if pk_values.get(pk) is None:
            raise ValueError(f"{pk} cannot be NULL for delete")

    where_clause = " AND ".join(
        [f"{pk} = {_quote_sql_value(pk_values.get(pk))}" for pk in pk_cols]
    )

    return f"""
        DELETE FROM {table_name}
        WHERE {where_clause}
    """


def _make_composite_key(row, pk_cols):
    return tuple(row.get(pk) for pk in pk_cols)


def _apply_contract_changes(current_data, original_data, columns, pk_col="contract_id"):
    current_data = current_data or []
    original_data = original_data or []

    current_by_id = {}
    original_by_id = {}
    missing_pk_rows = []

    for row in current_data:
        cleaned = _clean_row_for_sql(row, columns)
        row_id = cleaned.get(pk_col)

        if row_id is None:
            missing_pk_rows.append(cleaned)
        else:
            if row_id in current_by_id:
                raise ValueError(f"Duplicate {pk_col} found in current table data: {row_id}")
            current_by_id[row_id] = cleaned

    for row in original_data:
        cleaned = _clean_row_for_sql(row, columns)
        row_id = cleaned.get(pk_col)
        if row_id is not None:
            original_by_id[row_id] = cleaned

    deletes = []
    updates = []
    inserts = []

    for row_id in original_by_id:
        if row_id not in current_by_id:
            deletes.append(row_id)

    for row_id, current_row in current_by_id.items():
        if row_id in original_by_id:
            if not _rows_equal(current_row, original_by_id[row_id], columns):
                updates.append(current_row)
        else:
            inserts.append(current_row)

    if missing_pk_rows:
        raise ValueError(f"Every row must have a unique {pk_col} before applying changes")

    for row_id in deletes:
        _execute_query(_build_delete_query_single_pk(CONTRACT_TABLE_NAME, row_id, pk_col))

    for row in updates:
        _execute_query(_build_update_query_single_pk(CONTRACT_TABLE_NAME, row, columns, pk_col))

    for row in inserts:
        _execute_query(_build_insert_query(CONTRACT_TABLE_NAME, row, columns))

    return {
        "deleted": len(deletes),
        "updated": len(updates),
        "inserted": len(inserts),
    }


def _apply_commitment_changes(
    current_data,
    original_data,
    columns,
    pk_cols=("contract_id", "commitment_id"),
):
    current_data = current_data or []
    original_data = original_data or []

    current_by_key = {}
    original_by_key = {}
    missing_pk_rows = []

    for row in current_data:
        cleaned = _clean_row_for_sql(row, columns)
        key = _make_composite_key(cleaned, pk_cols)

        if any(v is None for v in key):
            missing_pk_rows.append(cleaned)
        else:
            if key in current_by_key:
                raise ValueError(f"Duplicate composite key found in commitment table: {key}")
            current_by_key[key] = cleaned

    for row in original_data:
        cleaned = _clean_row_for_sql(row, columns)
        key = _make_composite_key(cleaned, pk_cols)
        if not any(v is None for v in key):
            original_by_key[key] = cleaned

    deletes = []
    updates = []
    inserts = []

    for key, original_row in original_by_key.items():
        if key not in current_by_key:
            deletes.append({pk: original_row.get(pk) for pk in pk_cols})

    for key, current_row in current_by_key.items():
        if key in original_by_key:
            if not _rows_equal(current_row, original_by_key[key], columns):
                updates.append(current_row)
        else:
            inserts.append(current_row)

    if missing_pk_rows:
        raise ValueError(
            "Every commitment row must have both contract_id and commitment_id before applying changes"
        )

    for pk_values in deletes:
        _execute_query(
            _build_delete_query_composite_pk(COMMITMENT_TABLE_NAME, pk_values, pk_cols)
        )

    for row in updates:
        _execute_query(
            _build_update_query_composite_pk(COMMITMENT_TABLE_NAME, row, columns, pk_cols)
        )

    for row in inserts:
        _execute_query(_build_insert_query(COMMITMENT_TABLE_NAME, row, columns))

    return {
        "deleted": len(deletes),
        "updated": len(updates),
        "inserted": len(inserts),
    }


def _apply_pricing_changes(current_data, original_data, columns, table_name, pk_col="pricing_id"):
    current_data = current_data or []
    original_data = original_data or []

    current_by_id = {}
    original_by_id = {}
    missing_pk_rows = []

    for row in current_data:
        cleaned = _clean_row_for_sql(row, columns)
        row_id = cleaned.get(pk_col)

        if row_id is None:
            missing_pk_rows.append(cleaned)
        else:
            if row_id in current_by_id:
                raise ValueError(f"Duplicate {pk_col} found in current pricing table data: {row_id}")
            current_by_id[row_id] = cleaned

    for row in original_data:
        cleaned = _clean_row_for_sql(row, columns)
        row_id = cleaned.get(pk_col)
        if row_id is not None:
            original_by_id[row_id] = cleaned

    deletes = []
    updates = []
    inserts = []

    for row_id in original_by_id:
        if row_id not in current_by_id:
            deletes.append(row_id)

    for row_id, current_row in current_by_id.items():
        if row_id in original_by_id:
            if not _rows_equal(current_row, original_by_id[row_id], columns):
                updates.append(current_row)
        else:
            inserts.append(current_row)

    if missing_pk_rows:
        raise ValueError(f"Every pricing row must have a unique {pk_col} before applying changes")

    for row_id in deletes:
        _execute_query(_build_delete_query_single_pk(table_name, row_id, pk_col))

    for row in updates:
        _execute_query(_build_update_query_single_pk(table_name, row, columns, pk_col))

    for row in inserts:
        _execute_query(_build_insert_query(table_name, row, columns))

    return {
        "deleted": len(deletes),
        "updated": len(updates),
        "inserted": len(inserts),
    }


# ==============================
# FETCH DATA
# ==============================
def fetch_contract_table(limit: int = 500):
    query = f"""
        SELECT *
        FROM {CONTRACT_TABLE_NAME}
        LIMIT {limit}
    """
    return _run_query(query)


def fetch_commitment_table_by_contract_id(contract_id, limit: int = 500):
    query = f"""
        SELECT *
        FROM {COMMITMENT_TABLE_NAME}
        WHERE contract_id = {_quote_sql_value(contract_id)}
        LIMIT {limit}
    """
    return _run_query(query)


def fetch_pricing_physical_by_ids(contract_id, commitment_id, limit: int = 500):
    query = f"""
        SELECT *
        FROM {PRICING_PHYSICAL_TABLE_NAME}
        WHERE contract_id = {_quote_sql_value(contract_id)}
          AND commitment_id = {_quote_sql_value(commitment_id)}
        LIMIT {limit}
    """
    return _run_query(query)


def fetch_pricing_financial_by_ids(contract_id, commitment_id, limit: int = 500):
    query = f"""
        SELECT *
        FROM {PRICING_FINANCIAL_TABLE_NAME}
        WHERE contract_id = {_quote_sql_value(contract_id)}
          AND commitment_id = {_quote_sql_value(commitment_id)}
        LIMIT {limit}
    """
    return _run_query(query)


# ==============================
# STYLES
# ==============================
def _base_table_styles():
    return {
        "style_table": {
            "overflowX": "auto",
            "border": "1px solid #dbe2ea",
            "borderRadius": "12px",
        },
        "style_header": {
            "backgroundColor": "#f1f5f9",
            "fontWeight": "700",
            "textAlign": "left",
        },
        "style_cell": {
            "padding": "10px",
            "fontSize": "14px",
            "textAlign": "left",
            "whiteSpace": "nowrap",
            "minWidth": "140px",
        },
    }


def _empty_columns(placeholder_id):
    return [{"name": "Load data first", "id": placeholder_id, "editable": False}]


# ==============================
# LAYOUT
# ==============================
styles = _base_table_styles()

layout = html.Div(
    [
        dcc.Store(id="contract-original-data-store"),
        dcc.Store(id="contract-columns-store"),
        dcc.Store(id="commitment-original-data-store"),
        dcc.Store(id="commitment-columns-store"),
        dcc.Store(id="selected-contract-id-store"),
        dcc.Store(id="pricing-physical-original-data-store"),
        dcc.Store(id="pricing-physical-columns-store"),
        dcc.Store(id="pricing-physical-context-store"),
        dcc.Store(id="pricing-financial-original-data-store"),
        dcc.Store(id="pricing-financial-columns-store"),
        dcc.Store(id="pricing-financial-context-store"),
        dbc.Card(
            dbc.CardBody(
                [
                    html.H2(
                        "Contract Management",
                        style={"fontWeight": "700", "fontSize": "32px", "marginBottom": "6px"},
                    ),
                    html.P(
                        "View contract, commitment, and pricing detail records",
                        style={"color": "#6c757d", "marginBottom": "20px"},
                    ),

                    html.H4("Contracts", style={"fontWeight": "700", "marginBottom": "12px"}),

                    dbc.Button(
                        "Refresh",
                        id="contract-refresh-btn",
                        color="primary",
                        n_clicks=0,
                        style={"marginBottom": "12px", "marginRight": "10px"},
                    ),
                    dbc.Button(
                        "Copy Selected Contract Row",
                        id="copy-contract-row-btn",
                        color="secondary",
                        n_clicks=0,
                        style={"marginBottom": "12px", "marginRight": "10px"},
                    ),
                    dbc.Button(
                        "Delete Selected Contract Row",
                        id="delete-contract-row-btn",
                        color="danger",
                        n_clicks=0,
                        style={"marginBottom": "12px", "marginRight": "10px"},
                    ),
                    dbc.Button(
                        "Apply Contract Changes",
                        id="apply-contract-changes-btn",
                        color="success",
                        n_clicks=0,
                        style={"marginBottom": "12px"},
                    ),

                    html.Div(id="contract-action-status", style={"marginBottom": "16px"}),

                    dash_table.DataTable(
                        id="contract-table",
                        columns=_empty_columns("__contract_placeholder__"),
                        data=[],
                        page_size=15,
                        sort_action="native",
                        filter_action="native",
                        editable=True,
                        row_selectable="single",
                        selected_rows=[],
                        **styles,
                    ),

                    html.Br(),

                    dbc.Button(
                        "Load Commitment Records",
                        id="load-commitment-btn",
                        color="secondary",
                        n_clicks=0,
                        style={"marginBottom": "14px"},
                    ),

                    html.Hr(),

                    html.H4("Commitments", style={"fontWeight": "700", "marginBottom": "12px"}),

                    dbc.Button(
                        "Copy Selected Commitment Row",
                        id="copy-commitment-row-btn",
                        color="secondary",
                        n_clicks=0,
                        style={"marginBottom": "12px", "marginRight": "10px"},
                    ),
                    dbc.Button(
                        "Delete Selected Commitment Row",
                        id="delete-commitment-row-btn",
                        color="danger",
                        n_clicks=0,
                        style={"marginBottom": "12px", "marginRight": "10px"},
                    ),
                    dbc.Button(
                        "Apply Commitment Changes",
                        id="apply-commitment-changes-btn",
                        color="success",
                        n_clicks=0,
                        style={"marginBottom": "12px"},
                    ),

                    html.Div(id="commitment-action-status", style={"marginBottom": "16px"}),

                    dash_table.DataTable(
                        id="commitment-table",
                        columns=_empty_columns("__commitment_placeholder__"),
                        data=[],
                        page_size=15,
                        sort_action="native",
                        filter_action="native",
                        editable=True,
                        row_selectable="single",
                        selected_rows=[],
                        **styles,
                    ),

                    html.Br(),

                    dbc.Button(
                        "Load Pricing Records",
                        id="load-pricing-btn",
                        color="secondary",
                        n_clicks=0,
                        style={"marginBottom": "20px"},
                    ),

                    html.Hr(),

                    html.H4("Pricing Physical", style={"fontWeight": "700", "marginBottom": "12px"}),

                    dbc.Button(
                        "Copy Selected Physical Pricing Row",
                        id="copy-pricing-physical-row-btn",
                        color="secondary",
                        n_clicks=0,
                        style={"marginBottom": "12px", "marginRight": "10px"},
                    ),
                    dbc.Button(
                        "Delete Selected Physical Pricing Row",
                        id="delete-pricing-physical-row-btn",
                        color="danger",
                        n_clicks=0,
                        style={"marginBottom": "12px", "marginRight": "10px"},
                    ),
                    dbc.Button(
                        "Apply Physical Pricing Changes",
                        id="apply-pricing-physical-changes-btn",
                        color="success",
                        n_clicks=0,
                        style={"marginBottom": "12px"},
                    ),

                    html.Div(id="pricing-physical-action-status", style={"marginBottom": "16px"}),

                    dash_table.DataTable(
                        id="pricing-physical-table",
                        columns=_empty_columns("__pricing_physical_placeholder__"),
                        data=[],
                        page_size=15,
                        sort_action="native",
                        filter_action="native",
                        editable=True,
                        row_selectable="single",
                        selected_rows=[],
                        **styles,
                    ),

                    html.Br(),
                    html.Hr(),

                    html.H4("Pricing Financial", style={"fontWeight": "700", "marginBottom": "12px"}),

                    dbc.Button(
                        "Copy Selected Financial Pricing Row",
                        id="copy-pricing-financial-row-btn",
                        color="secondary",
                        n_clicks=0,
                        style={"marginBottom": "12px", "marginRight": "10px"},
                    ),
                    dbc.Button(
                        "Delete Selected Financial Pricing Row",
                        id="delete-pricing-financial-row-btn",
                        color="danger",
                        n_clicks=0,
                        style={"marginBottom": "12px", "marginRight": "10px"},
                    ),
                    dbc.Button(
                        "Apply Financial Pricing Changes",
                        id="apply-pricing-financial-changes-btn",
                        color="success",
                        n_clicks=0,
                        style={"marginBottom": "12px"},
                    ),

                    html.Div(id="pricing-financial-action-status", style={"marginBottom": "16px"}),

                    dash_table.DataTable(
                        id="pricing-financial-table",
                        columns=_empty_columns("__pricing_financial_placeholder__"),
                        data=[],
                        page_size=15,
                        sort_action="native",
                        filter_action="native",
                        editable=True,
                        row_selectable="single",
                        selected_rows=[],
                        **styles,
                    ),
                ]
            ),
            style={"borderRadius": "16px", "boxShadow": "0 6px 18px rgba(0,0,0,0.05)"},
        )
    ]
)


# ==============================
# CALLBACKS
# ==============================
def contract_management_tab_callbacks(app):
    @app.callback(
        Output("contract-table", "columns"),
        Output("contract-table", "data"),
        Output("contract-table", "selected_rows"),
        Output("contract-original-data-store", "data"),
        Output("contract-columns-store", "data"),
        Output("contract-action-status", "children"),
        Input("contract-refresh-btn", "n_clicks"),
        Input("copy-contract-row-btn", "n_clicks"),
        Input("delete-contract-row-btn", "n_clicks"),
        Input("apply-contract-changes-btn", "n_clicks"),
        State("contract-table", "data"),
        State("contract-table", "selected_rows"),
        State("contract-original-data-store", "data"),
        State("contract-columns-store", "data"),
        prevent_initial_call=True,
    )
    def handle_contract_actions(
        refresh_clicks,
        copy_clicks,
        delete_clicks,
        apply_clicks,
        current_data,
        selected_rows,
        original_data,
        columns_store,
    ):
        trigger = ctx.triggered_id

        if trigger == "contract-refresh-btn":
            try:
                cols, data = fetch_contract_table()
                table_columns = [{"name": c, "id": c, "editable": True} for c in cols]
                return (
                    table_columns,
                    data,
                    [],
                    data,
                    cols,
                    dbc.Alert("Contract table loaded", color="info"),
                )
            except Exception as e:
                return (
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    dbc.Alert(f"Error loading contract table: {str(e)}", color="danger"),
                )

        if not columns_store:
            return (
                no_update,
                no_update,
                no_update,
                no_update,
                no_update,
                dbc.Alert("Load the contract table first", color="warning"),
            )

        if trigger == "copy-contract-row-btn":
            if not selected_rows:
                return (
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    dbc.Alert("Please select a contract row first", color="warning"),
                )

            idx = selected_rows[0]
            if idx >= len(current_data):
                return (
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    dbc.Alert("Selected row is out of range", color="warning"),
                )

            updated_data = list(current_data)
            copied_row = dict(updated_data[idx])

            if "contract_id" in copied_row:
                copied_row["contract_id"] = None

            for audit_col in ["created_at", "updated_at", "creation_dtm", "modification_dtm"]:
                if audit_col in copied_row:
                    copied_row[audit_col] = None

            updated_data.insert(idx + 1, copied_row)

            return (
                no_update,
                updated_data,
                [idx + 1],
                no_update,
                no_update,
                dbc.Alert(
                    "Row copied below selected row. Enter a new contract_id before applying changes.",
                    color="info",
                ),
            )

        if trigger == "delete-contract-row-btn":
            if not selected_rows:
                return (
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    dbc.Alert("Please select a contract row first", color="warning"),
                )

            idx = selected_rows[0]
            if idx >= len(current_data):
                return (
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    dbc.Alert("Selected row is out of range", color="warning"),
                )

            updated_data = list(current_data)
            deleted_row = updated_data.pop(idx)

            return (
                no_update,
                updated_data,
                [],
                no_update,
                no_update,
                dbc.Alert(
                    f"Row removed in UI. Click Apply Contract Changes to persist delete. contract_id = {deleted_row.get('contract_id')}",
                    color="warning",
                ),
            )

        if trigger == "apply-contract-changes-btn":
            try:
                result = _apply_contract_changes(
                    current_data=current_data,
                    original_data=original_data,
                    columns=columns_store,
                    pk_col="contract_id",
                )
                cols, data = fetch_contract_table()
                table_columns = [{"name": c, "id": c, "editable": True} for c in cols]

                return (
                    table_columns,
                    data,
                    [],
                    data,
                    cols,
                    dbc.Alert(
                        f"Contract changes applied successfully | Inserted: {result['inserted']} | Updated: {result['updated']} | Deleted: {result['deleted']}",
                        color="success",
                    ),
                )
            except Exception as e:
                return (
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    dbc.Alert(f"Failed to apply contract changes: {str(e)}", color="danger"),
                )

        raise PreventUpdate

    @app.callback(
    Output("commitment-table", "columns"),
    Output("commitment-table", "data"),
    Output("commitment-table", "selected_rows"),
    Output("commitment-original-data-store", "data"),
    Output("commitment-columns-store", "data"),
    Output("selected-contract-id-store", "data"),
    Output("commitment-action-status", "children"),
    Input("load-commitment-btn", "n_clicks"),
    Input("copy-commitment-row-btn", "n_clicks"),
    Input("delete-commitment-row-btn", "n_clicks"),
    Input("apply-commitment-changes-btn", "n_clicks"),
    State("contract-table", "selected_rows"),
    State("contract-table", "derived_virtual_data"),
    State("commitment-table", "data"),
    State("commitment-table", "selected_rows"),
    State("commitment-original-data-store", "data"),
    State("commitment-columns-store", "data"),
    State("selected-contract-id-store", "data"),
    prevent_initial_call=True,
)
    def handle_commitment_actions(
        load_clicks,
        copy_clicks,
        delete_clicks,
        apply_clicks,
        contract_selected_rows,
        contract_visible_rows,
        current_data,
        commitment_selected_rows,
        original_data,
        columns_store,
        selected_contract_id,
    ):
        trigger = ctx.triggered_id

        # LOAD COMMITMENTS
        if trigger == "load-commitment-btn":
            if not contract_selected_rows or not contract_visible_rows:
                return (
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    dbc.Alert("Please select a contract row first", color="warning"),
                )

            try:
                idx = contract_selected_rows[0]
                if idx >= len(contract_visible_rows):
                    return (
                        no_update,
                        no_update,
                        no_update,
                        no_update,
                        no_update,
                        no_update,
                        dbc.Alert("Selected contract row is out of range", color="warning"),
                    )

                selected_row = contract_visible_rows[idx]
                contract_id = selected_row.get("contract_id")

                if contract_id is None:
                    return (
                        no_update,
                        no_update,
                        no_update,
                        no_update,
                        no_update,
                        no_update,
                        dbc.Alert("Selected contract row does not contain contract_id", color="warning"),
                    )

                cols, data = fetch_commitment_table_by_contract_id(contract_id)
                table_columns = [{"name": c, "id": c, "editable": True} for c in cols]

                return (
                    table_columns,
                    data,
                    [],
                    data,
                    cols,
                    contract_id,
                    dbc.Alert(f"Commitment records loaded for contract_id = {contract_id}", color="info"),
                )

            except Exception as e:
                return (
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    dbc.Alert(f"Error loading commitment table: {str(e)}", color="danger"),
                )

        if not columns_store:
            return (
                no_update,
                no_update,
                no_update,
                no_update,
                no_update,
                no_update,
                dbc.Alert("Load commitment records first", color="warning"),
            )

        # COPY COMMITMENT ROW
        if trigger == "copy-commitment-row-btn":
            if not commitment_selected_rows:
                return (
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    dbc.Alert("Please select a commitment row first", color="warning"),
                )

            idx = commitment_selected_rows[0]
            if idx >= len(current_data):
                return (
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    dbc.Alert("Selected commitment row is out of range", color="warning"),
                )

            updated_data = list(current_data)
            copied_row = dict(updated_data[idx])

            if "commitment_id" in copied_row:
                copied_row["commitment_id"] = None

            if selected_contract_id is not None and "contract_id" in copied_row:
                copied_row["contract_id"] = selected_contract_id

            for audit_col in ["created_at", "updated_at", "creation_dtm", "modification_dtm"]:
                if audit_col in copied_row:
                    copied_row[audit_col] = None

            updated_data.insert(idx + 1, copied_row)

            return (
                no_update,
                updated_data,
                [idx + 1],
                no_update,
                no_update,
                no_update,
                dbc.Alert(
                    "Commitment row copied below selected row. Enter a new commitment_id before applying changes.",
                    color="info",
                ),
            )

        # DELETE COMMITMENT ROW
        if trigger == "delete-commitment-row-btn":
            if not commitment_selected_rows:
                return (
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    dbc.Alert("Please select a commitment row first", color="warning"),
                )

            idx = commitment_selected_rows[0]
            if idx >= len(current_data):
                return (
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    dbc.Alert("Selected commitment row is out of range", color="warning"),
                )

            updated_data = list(current_data)
            deleted_row = updated_data.pop(idx)

            return (
                no_update,
                updated_data,
                [],
                no_update,
                no_update,
                no_update,
                dbc.Alert(
                    f"Commitment row removed in UI. Click Apply Commitment Changes to persist delete. contract_id = {deleted_row.get('contract_id')}, commitment_id = {deleted_row.get('commitment_id')}",
                    color="warning",
                ),
            )

        # APPLY COMMITMENT CHANGES
        if trigger == "apply-commitment-changes-btn":
            try:
                result = _apply_commitment_changes(
                    current_data=current_data,
                    original_data=original_data,
                    columns=columns_store,
                    pk_cols=("contract_id", "commitment_id"),
                )

                if selected_contract_id is None:
                    return (
                        no_update,
                        no_update,
                        no_update,
                        no_update,
                        no_update,
                        no_update,
                        dbc.Alert(
                            "Commitment changes applied, but no selected contract found to reload rows.",
                            color="warning",
                        ),
                    )

                cols, data = fetch_commitment_table_by_contract_id(selected_contract_id)
                table_columns = [{"name": c, "id": c, "editable": True} for c in cols]

                return (
                    table_columns,
                    data,
                    [],
                    data,
                    cols,
                    selected_contract_id,
                    dbc.Alert(
                        f"Commitment changes applied successfully | Inserted: {result['inserted']} | Updated: {result['updated']} | Deleted: {result['deleted']}",
                        color="success",
                    ),
                )

            except Exception as e:
                return (
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    dbc.Alert(f"Failed to apply commitment changes: {str(e)}", color="danger"),
                )

        raise PreventUpdate

    @app.callback(
        Output("pricing-physical-table", "columns"),
        Output("pricing-physical-table", "data"),
        Output("pricing-physical-table", "selected_rows"),
        Output("pricing-physical-original-data-store", "data"),
        Output("pricing-physical-columns-store", "data"),
        Output("pricing-physical-context-store", "data"),
        Output("pricing-physical-action-status", "children"),
        Input("load-pricing-btn", "n_clicks"),
        Input("copy-pricing-physical-row-btn", "n_clicks"),
        Input("delete-pricing-physical-row-btn", "n_clicks"),
        Input("apply-pricing-physical-changes-btn", "n_clicks"),
        State("commitment-table", "selected_rows"),
        State("commitment-table", "derived_virtual_data"),
        State("pricing-physical-table", "data"),
        State("pricing-physical-table", "selected_rows"),
        State("pricing-physical-original-data-store", "data"),
        State("pricing-physical-columns-store", "data"),
        State("pricing-physical-context-store", "data"),
        prevent_initial_call=True,
    )
    def handle_pricing_physical_actions(
        load_clicks,
        copy_clicks,
        delete_clicks,
        apply_clicks,
        commitment_selected_rows,
        commitment_visible_rows,
        current_data,
        pricing_selected_rows,
        original_data,
        columns_store,
        context_store,
    ):
        trigger = ctx.triggered_id

        if trigger == "load-pricing-btn":
            if not commitment_selected_rows or not commitment_visible_rows:
                return (
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    dbc.Alert("Please select a commitment row first", color="warning"),
                )

            try:
                idx = commitment_selected_rows[0]
                if idx >= len(commitment_visible_rows):
                    return (
                        no_update,
                        no_update,
                        no_update,
                        no_update,
                        no_update,
                        no_update,
                        dbc.Alert("Selected commitment row is out of range", color="warning"),
                    )

                selected_row = commitment_visible_rows[idx]
                contract_id = selected_row.get("contract_id")
                commitment_id = selected_row.get("commitment_id")

                if contract_id is None or commitment_id is None:
                    return (
                        no_update,
                        no_update,
                        no_update,
                        no_update,
                        no_update,
                        no_update,
                        dbc.Alert("Selected commitment row must contain contract_id and commitment_id", color="warning"),
                    )

                cols, data = fetch_pricing_physical_by_ids(contract_id, commitment_id)
                table_columns = [{"name": c, "id": c, "editable": True} for c in cols]
                context = {"contract_id": contract_id, "commitment_id": commitment_id}

                return (
                    table_columns,
                    data,
                    [],
                    data,
                    cols,
                    context,
                    dbc.Alert(
                        f"Physical pricing loaded for contract_id = {contract_id}, commitment_id = {commitment_id}",
                        color="info",
                    ),
                )
            except Exception as e:
                return (
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    dbc.Alert(f"Error loading physical pricing table: {str(e)}", color="danger"),
                )

        if not columns_store:
            return (
                no_update,
                no_update,
                no_update,
                no_update,
                no_update,
                no_update,
                dbc.Alert("Load physical pricing records first", color="warning"),
            )

        if trigger == "copy-pricing-physical-row-btn":
            if not pricing_selected_rows:
                return (
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    dbc.Alert("Please select a physical pricing row first", color="warning"),
                )

            idx = pricing_selected_rows[0]
            if idx >= len(current_data):
                return (
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    dbc.Alert("Selected physical pricing row is out of range", color="warning"),
                )

            updated_data = list(current_data)
            copied_row = dict(updated_data[idx])

            if "pricing_id" in copied_row:
                copied_row["pricing_id"] = None

            for audit_col in ["created_at", "updated_at", "creation_dtm", "modification_dtm"]:
                if audit_col in copied_row:
                    copied_row[audit_col] = None

            updated_data.insert(idx + 1, copied_row)

            return (
                no_update,
                updated_data,
                [idx + 1],
                no_update,
                no_update,
                no_update,
                dbc.Alert(
                    "Physical pricing row copied below selected row. Enter a new pricing_id before applying changes.",
                    color="info",
                ),
            )

        if trigger == "delete-pricing-physical-row-btn":
            if not pricing_selected_rows:
                return (
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    dbc.Alert("Please select a physical pricing row first", color="warning"),
                )

            idx = pricing_selected_rows[0]
            if idx >= len(current_data):
                return (
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    dbc.Alert("Selected physical pricing row is out of range", color="warning"),
                )

            updated_data = list(current_data)
            deleted_row = updated_data.pop(idx)

            return (
                no_update,
                updated_data,
                [],
                no_update,
                no_update,
                no_update,
                dbc.Alert(
                    f"Physical pricing row removed in UI. Click Apply Physical Pricing Changes to persist delete. pricing_id = {deleted_row.get('pricing_id')}",
                    color="warning",
                ),
            )

        if trigger == "apply-pricing-physical-changes-btn":
            try:
                result = _apply_pricing_changes(
                    current_data=current_data,
                    original_data=original_data,
                    columns=columns_store,
                    table_name=PRICING_PHYSICAL_TABLE_NAME,
                    pk_col="pricing_id",
                )

                if not context_store:
                    return (
                        no_update,
                        no_update,
                        no_update,
                        no_update,
                        no_update,
                        no_update,
                        dbc.Alert("Physical pricing changes applied, but no context found to reload data.", color="warning"),
                    )

                contract_id = context_store.get("contract_id")
                commitment_id = context_store.get("commitment_id")
                cols, data = fetch_pricing_physical_by_ids(contract_id, commitment_id)

                return (
                    [{"name": c, "id": c, "editable": True} for c in cols],
                    data,
                    [],
                    data,
                    cols,
                    context_store,
                    dbc.Alert(
                        f"Physical pricing changes applied successfully | Inserted: {result['inserted']} | Updated: {result['updated']} | Deleted: {result['deleted']}",
                        color="success",
                    ),
                )
            except Exception as e:
                return (
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    dbc.Alert(f"Failed to apply physical pricing changes: {str(e)}", color="danger"),
                )

        raise PreventUpdate

    @app.callback(
        Output("pricing-financial-table", "columns"),
        Output("pricing-financial-table", "data"),
        Output("pricing-financial-table", "selected_rows"),
        Output("pricing-financial-original-data-store", "data"),
        Output("pricing-financial-columns-store", "data"),
        Output("pricing-financial-context-store", "data"),
        Output("pricing-financial-action-status", "children"),
        Input("load-pricing-btn", "n_clicks"),
        Input("copy-pricing-financial-row-btn", "n_clicks"),
        Input("delete-pricing-financial-row-btn", "n_clicks"),
        Input("apply-pricing-financial-changes-btn", "n_clicks"),
        State("commitment-table", "selected_rows"),
        State("commitment-table", "derived_virtual_data"),
        State("pricing-financial-table", "data"),
        State("pricing-financial-table", "selected_rows"),
        State("pricing-financial-original-data-store", "data"),
        State("pricing-financial-columns-store", "data"),
        State("pricing-financial-context-store", "data"),
        prevent_initial_call=True,
    )
    def handle_pricing_financial_actions(
        load_clicks,
        copy_clicks,
        delete_clicks,
        apply_clicks,
        commitment_selected_rows,
        commitment_visible_rows,
        current_data,
        pricing_selected_rows,
        original_data,
        columns_store,
        context_store,
    ):
        trigger = ctx.triggered_id

        if trigger == "load-pricing-btn":
            if not commitment_selected_rows or not commitment_visible_rows:
                return (
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    dbc.Alert("Please select a commitment row first", color="warning"),
                )

            try:
                idx = commitment_selected_rows[0]
                if idx >= len(commitment_visible_rows):
                    return (
                        no_update,
                        no_update,
                        no_update,
                        no_update,
                        no_update,
                        no_update,
                        dbc.Alert("Selected commitment row is out of range", color="warning"),
                    )

                selected_row = commitment_visible_rows[idx]
                contract_id = selected_row.get("contract_id")
                commitment_id = selected_row.get("commitment_id")

                if contract_id is None or commitment_id is None:
                    return (
                        no_update,
                        no_update,
                        no_update,
                        no_update,
                        no_update,
                        no_update,
                        dbc.Alert("Selected commitment row must contain contract_id and commitment_id", color="warning"),
                    )

                cols, data = fetch_pricing_financial_by_ids(contract_id, commitment_id)
                table_columns = [{"name": c, "id": c, "editable": True} for c in cols]
                context = {"contract_id": contract_id, "commitment_id": commitment_id}

                return (
                    table_columns,
                    data,
                    [],
                    data,
                    cols,
                    context,
                    dbc.Alert(
                        f"Financial pricing loaded for contract_id = {contract_id}, commitment_id = {commitment_id}",
                        color="info",
                    ),
                )
            except Exception as e:
                return (
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    dbc.Alert(f"Error loading financial pricing table: {str(e)}", color="danger"),
                )

        if not columns_store:
            return (
                no_update,
                no_update,
                no_update,
                no_update,
                no_update,
                no_update,
                dbc.Alert("Load financial pricing records first", color="warning"),
            )

        if trigger == "copy-pricing-financial-row-btn":
            if not pricing_selected_rows:
                return (
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    dbc.Alert("Please select a financial pricing row first", color="warning"),
                )

            idx = pricing_selected_rows[0]
            if idx >= len(current_data):
                return (
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    dbc.Alert("Selected financial pricing row is out of range", color="warning"),
                )

            updated_data = list(current_data)
            copied_row = dict(updated_data[idx])

            if "pricing_id" in copied_row:
                copied_row["pricing_id"] = None

            for audit_col in ["created_at", "updated_at", "creation_dtm", "modification_dtm"]:
                if audit_col in copied_row:
                    copied_row[audit_col] = None

            updated_data.insert(idx + 1, copied_row)

            return (
                no_update,
                updated_data,
                [idx + 1],
                no_update,
                no_update,
                no_update,
                dbc.Alert(
                    "Financial pricing row copied below selected row. Enter a new pricing_id before applying changes.",
                    color="info",
                ),
            )

        if trigger == "delete-pricing-financial-row-btn":
            if not pricing_selected_rows:
                return (
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    dbc.Alert("Please select a financial pricing row first", color="warning"),
                )

            idx = pricing_selected_rows[0]
            if idx >= len(current_data):
                return (
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    dbc.Alert("Selected financial pricing row is out of range", color="warning"),
                )

            updated_data = list(current_data)
            deleted_row = updated_data.pop(idx)

            return (
                no_update,
                updated_data,
                [],
                no_update,
                no_update,
                no_update,
                dbc.Alert(
                    f"Financial pricing row removed in UI. Click Apply Financial Pricing Changes to persist delete. pricing_id = {deleted_row.get('pricing_id')}",
                    color="warning",
                ),
            )

        if trigger == "apply-pricing-financial-changes-btn":
            try:
                result = _apply_pricing_changes(
                    current_data=current_data,
                    original_data=original_data,
                    columns=columns_store,
                    table_name=PRICING_FINANCIAL_TABLE_NAME,
                    pk_col="pricing_id",
                )

                if not context_store:
                    return (
                        no_update,
                        no_update,
                        no_update,
                        no_update,
                        no_update,
                        no_update,
                        dbc.Alert("Financial pricing changes applied, but no context found to reload data.", color="warning"),
                    )

                contract_id = context_store.get("contract_id")
                commitment_id = context_store.get("commitment_id")
                cols, data = fetch_pricing_financial_by_ids(contract_id, commitment_id)

                return (
                    [{"name": c, "id": c, "editable": True} for c in cols],
                    data,
                    [],
                    data,
                    cols,
                    context_store,
                    dbc.Alert(
                        f"Financial pricing changes applied successfully | Inserted: {result['inserted']} | Updated: {result['updated']} | Deleted: {result['deleted']}",
                        color="success",
                    ),
                )
            except Exception as e:
                return (
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    no_update,
                    dbc.Alert(f"Failed to apply financial pricing changes: {str(e)}", color="danger"),
                )

        raise PreventUpdate