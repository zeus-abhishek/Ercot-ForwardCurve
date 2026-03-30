import json
import time
import requests
import dash_bootstrap_components as dbc
from databricks import sql
from dash import html, dcc, Input, Output, State, dash_table

DATABRICKS_HOST = "https://adb-1883699785453254.14.azuredatabricks.net"
DATABRICKS_TOKEN = "dapi40875bbc774e0e520b704b4874ce7053-2"
NOTEBOOK_PATH = "/Shared/fpc_batch_07/notebook01_orchestrator_v5"
DATABRICKS_JOB_ID = 991481587659271

REQUEST_TIMEOUT_SECS = 60
POLL_INTERVAL_SECS = 3
MAX_WAIT_SECS = 600

SQL_SERVER_HOSTNAME = "adb-1883699785453254.14.azuredatabricks.net"
SQL_HTTP_PATH = "/sql/protocolv1/o/1883699785453254/0913-011503-9iotf0fj"


def _get_sql_connection():
    return sql.connect(
        server_hostname=SQL_SERVER_HOSTNAME,
        http_path=SQL_HTTP_PATH,
        access_token=DATABRICKS_TOKEN,
    )


def _sql_escape(value: str) -> str:
    return (value or "").replace("'", "''")


def fetch_run_ids():

    try:
        connection = _get_sql_connection()
        cursor = connection.cursor()

        cursor.execute("""
            SELECT DISTINCT run_id
            FROM main.default.engine_pricing_result
            ORDER BY run_id DESC
        """)
        rows = cursor.fetchall()

        cursor.close()
        connection.close()

        return [{"label": str(r[0]), "value": str(r[0])} for r in rows]
    except Exception as e:
        print("Error fetching run_ids:", e)
        return []


def fetch_esi_ids_for_run(run_id: str):
    if not run_id:
        return []

    try:
        safe_run_id = _sql_escape(run_id)

        connection = _get_sql_connection()
        cursor = connection.cursor()

        cursor.execute(f"""
            SELECT DISTINCT esi_id
            FROM main.default.engine_pricing_result
            WHERE run_id = '{safe_run_id}'
            ORDER BY esi_id
        """)
        rows = cursor.fetchall()

        cursor.close()
        connection.close()

        return [{"label": str(r[0]), "value": str(r[0])} for r in rows]
    except Exception as e:
        print("Error fetching esi_ids:", e)
        return []


def fetch_pricing_summary_for_run(run_id: str):
    if not run_id:
        return {"avg_price": None, "rows": []}

    try:
        safe_run_id = _sql_escape(run_id)

        connection = _get_sql_connection()
        cursor = connection.cursor()

        cursor.execute(f"""
            SELECT
                esi_id,
                final_price_per_mwh
            FROM main.default.engine_pricing_result
            WHERE run_id = '{safe_run_id}'
            ORDER BY esi_id
        """)
        rows = cursor.fetchall()

        cursor.execute(f"""
            SELECT AVG(final_price_per_mwh) AS avg_price
            FROM main.default.engine_pricing_result
            WHERE run_id = '{safe_run_id}'
        """)
        avg_row = cursor.fetchone()

        cursor.close()
        connection.close()

        parsed_rows = [
            {
                "esi_id": str(row[0]),
                "final_price_per_mwh": row[1],
            }
            for row in rows
        ]

        avg_price = avg_row[0] if avg_row else None

        return {
            "avg_price": avg_price,
            "rows": parsed_rows,
        }

    except Exception as e:
        print("Error fetching pricing summary:", e)
        return {"avg_price": None, "rows": []}


def fetch_cost_components_for_run(run_id: str):
    if not run_id:
        return []

    try:
        safe_run_id = _sql_escape(run_id)

        connection = _get_sql_connection()
        cursor = connection.cursor()

        cursor.execute(f"""
            SELECT
                run_id,
                esi_id,
                cost_type,
                avg_price_per_mwh,
                pct_of_total
            FROM main.default.engine_cost_components
            WHERE run_id = '{safe_run_id}'
            ORDER BY cost_type, esi_id
        """)

        rows = cursor.fetchall()

        cursor.close()
        connection.close()

        if not rows:
            return []

        esi_ids = sorted({str(row[1]) for row in rows if row[1] is not None})
        pivot_map = {}

        for row in rows:
            row_run_id = str(row[0]) if row[0] is not None else ""
            esi_id = str(row[1]) if row[1] is not None else ""
            cost_type = str(row[2]) if row[2] is not None else ""
            avg_price_per_mwh = float(row[3]) if row[3] is not None else 0.0
            pct_of_total = row[4]

            if cost_type not in pivot_map:
                pivot_map[cost_type] = {
                    "cost_type": cost_type,
                    "run_id": row_run_id,
                    "pct_of_total": pct_of_total,
                }
                for e in esi_ids:
                    pivot_map[cost_type][e] = 0.0
                pivot_map[cost_type]["total_price"] = 0.0

            if esi_id:
                pivot_map[cost_type][esi_id] = avg_price_per_mwh

            pivot_map[cost_type]["total_price"] += avg_price_per_mwh

            if pivot_map[cost_type]["pct_of_total"] is None and pct_of_total is not None:
                pivot_map[cost_type]["pct_of_total"] = pct_of_total

        final_rows = []
        for cost_type in sorted(pivot_map.keys()):
            record = pivot_map[cost_type]

            for e in esi_ids:
                record[e] = round(float(record[e]), 4)

            record["total_price"] = round(float(record["total_price"]), 4)

            if record["pct_of_total"] is not None:
                record["pct_of_total"] = round(float(record["pct_of_total"]), 4)

            final_rows.append(record)

        return final_rows

    except Exception as e:
        print("Error fetching cost components:", e)
        return []


def fetch_bin_spine_for_selection(run_id: str, cost_type: str, esi_id: str):
    if not run_id or not cost_type or not esi_id:
        return []

    try:
        safe_run_id = _sql_escape(run_id)
        safe_cost_type = _sql_escape(cost_type)
        safe_esi_id = _sql_escape(esi_id)

        connection = _get_sql_connection()
        cursor = connection.cursor()

        cursor.execute(f"""
            SELECT
                esi_id,
                as_of_date,
                cost_type,
                load_zone,
                curve_name,
                bin_start,
                bin_end,
                bin_label,
                price
            FROM main.default.engine_cost_component_bin_spine
            WHERE run_id = '{safe_run_id}'
              AND cost_type = '{safe_cost_type}'
              AND esi_id = '{safe_esi_id}'
            ORDER BY bin_start, bin_end
        """)

        rows = cursor.fetchall()

        cursor.close()
        connection.close()

        if not rows:
            return []

        pivot_map = {}
        all_bins = []

        for row in rows:
            row_esi_id = row[0]
            as_of_date = row[1]
            row_cost_type = row[2]
            load_zone = row[3]
            curve_name = row[4]
            bin_start = row[5]
            bin_end = row[6]
            bin_label = row[7]
            price = row[8]

            # Date computed from bin_start / bin_end
            # using the calendar date from bin_start
            date_value = None
            if bin_start is not None:
                try:
                    date_value = str(bin_start)[:10]
                except Exception:
                    date_value = str(bin_start)

            bin_col = str(bin_label) if bin_label is not None else f"{bin_start}_{bin_end}"

            if bin_col not in all_bins:
                all_bins.append(bin_col)

            key = (
                str(date_value),
                str(as_of_date) if as_of_date is not None else "",
                str(row_cost_type) if row_cost_type is not None else "",
                str(load_zone) if load_zone is not None else "",
                str(curve_name) if curve_name is not None else "",
            )

            if key not in pivot_map:
                pivot_map[key] = {
                    "Date": str(date_value),
                    "as_of_date": str(as_of_date) if as_of_date is not None else "",
                    "cost_type": str(row_cost_type) if row_cost_type is not None else "",
                    "load_zone": str(load_zone) if load_zone is not None else "",
                    "curve_name": str(curve_name) if curve_name is not None else "",
                    "total_price": 0.0,
                }

            value = float(price) if price is not None else 0.0
            pivot_map[key][bin_col] = round(value, 4)
            pivot_map[key]["total_price"] += value

        final_rows = []
        for key in sorted(pivot_map.keys()):
            record = pivot_map[key]

            for bin_col in all_bins:
                if bin_col not in record:
                    record[bin_col] = None

            record["total_price"] = round(record["total_price"], 4)
            final_rows.append(record)

        return final_rows

    except Exception as e:
        print("Error fetching bin spine details:", e)
        return []


layout = html.Div(
    [
        dbc.Card(
            [
                dbc.CardBody(
                    [
                        html.Div(
                            [
                                html.H2(
                                    "ERCOT C&I Pricing",
                                    style={
                                        "fontWeight": "700",
                                        "fontSize": "36px",
                                        "color": "#1f2d3d",
                                        "marginBottom": "6px",
                                    },
                                ),
                                html.P(
                                    "Submit pricing parameters and retrieve the final price breakdown",
                                    style={
                                        "color": "#6c757d",
                                        "fontSize": "16px",
                                        "marginBottom": "28px",
                                    },
                                ),
                            ]
                        ),

                        dbc.Row(
                            [
                                dbc.Col(
                                    [
                                        dbc.Label(
                                            "ESI IDs",
                                            style={
                                                "fontWeight": "600",
                                                "fontSize": "15px",
                                                "color": "#31475e",
                                                "marginBottom": "10px",
                                            },
                                        ),
                                        dbc.Textarea(
                                            id="pricing-esi-ids",
                                            placeholder="Enter one or more ESI IDs",
                                            style={
                                                "minHeight": "100px",
                                                "resize": "vertical",
                                                "borderRadius": "12px",
                                                "fontSize": "15px",
                                                "padding": "12px",
                                                "border": "1px solid #cfd6df",
                                            },
                                        ),
                                        html.Div(
                                            "Accepted formats: comma-separated values or JSON array",
                                            style={
                                                "fontSize": "12px",
                                                "color": "#7a8694",
                                                "marginTop": "8px",
                                            },
                                        ),
                                    ],
                                    width=12,
                                    className="mb-4",
                                ),
                            ]
                        ),

                        dbc.Row(
                            [
                                dbc.Col(
                                    [
                                        dbc.Label("As-of Date"),
                                        dbc.Input(
                                            id="pricing-as-of-date",
                                            type="date",
                                            style={"height": "48px", "borderRadius": "12px"},
                                        ),
                                    ],
                                    md=3,
                                    className="mb-3",
                                ),
                                dbc.Col(
                                    [
                                        dbc.Label("From Delivery Date"),
                                        dbc.Input(
                                            id="pricing-from-delivery-date",
                                            type="date",
                                            style={"height": "48px", "borderRadius": "12px"},
                                        ),
                                    ],
                                    md=3,
                                    className="mb-3",
                                ),
                                dbc.Col(
                                    [
                                        dbc.Label("To Delivery Date"),
                                        dbc.Input(
                                            id="pricing-to-delivery-date",
                                            type="date",
                                            style={"height": "48px", "borderRadius": "12px"},
                                        ),
                                    ],
                                    md=3,
                                    className="mb-3",
                                ),
                                dbc.Col(
                                    [
                                        dbc.Label("Options"),
                                        dbc.Checklist(
                                            id="pricing-options-checklist",
                                            options=[
                                                {
                                                    "label": "Compute Delta Exposure",
                                                    "value": "true",
                                                }
                                            ],
                                            value=[],
                                            switch=True,
                                        ),
                                    ],
                                    md=3,
                                    className="mb-3",
                                ),
                            ]
                        ),

                        html.Div(
                            dbc.Button(
                                "Submit",
                                id="pricing-submit-btn",
                                color="primary",
                                n_clicks=0,
                                style={
                                    "borderRadius": "12px",
                                    "padding": "10px 24px",
                                    "fontWeight": "600",
                                },
                            ),
                            className="mb-4",
                        ),

                        html.Hr(),

                        dcc.Loading(
                            id="pricing-loading",
                            type="default",
                            children=html.Div(
                                id="pricing-response-container",
                                children=dbc.Alert(
                                    "Your pricing results will appear here after submission",
                                    color="light",
                                ),
                            ),
                        ),

                        html.Div(
                            [
                                dbc.Row(
                                    [
                                        dbc.Col(
                                            [
                                                dbc.Label(
                                                    "Select Run Id",
                                                    style={"fontWeight": "600"},
                                                ),
                                                dcc.Dropdown(
                                                    id="select-run-id-dropdown",
                                                    options=[],
                                                    placeholder="Select Run ID",
                                                ),
                                            ],
                                            md=6,
                                        ),
                                        dbc.Col(
                                            [
                                                dbc.Label(
                                                    "Select ESI Id",
                                                    style={"fontWeight": "600"},
                                                ),
                                                dcc.Dropdown(
                                                    id="select-esi-id-dropdown",
                                                    options=[],
                                                    placeholder="Select ESI ID",
                                                ),
                                            ],
                                            md=6,
                                        ),
                                    ],
                                    className="mt-4",
                                )
                            ]
                        ),

                        html.Div(
                            id="selected-run-summary-container",
                            className="mt-4",
                            children=dbc.Alert(
                                "Select a Run ID to view pricing summary",
                                color="light",
                            ),
                        ),
                    ]
                )
            ],
            style={
                "width": "100%",
                "borderRadius": "16px",
                "boxShadow": "0 6px 18px rgba(0,0,0,0.05)",
            },
        )
    ],
    style={"width": "100%"},
)


def _headers():
    return {
        "Authorization": f"Bearer {DATABRICKS_TOKEN}",
        "Content-Type": "application/json",
    }


def _run_job(notebook_params):
    url = f"{DATABRICKS_HOST}/api/2.1/jobs/run-now"
    payload = {
        "job_id": DATABRICKS_JOB_ID,
        "notebook_params": notebook_params,
    }

    response = requests.post(
        url,
        headers=_headers(),
        json=payload,
        timeout=REQUEST_TIMEOUT_SECS,
    )
    response.raise_for_status()
    return response.json()


def _get_run(run_id):
    url = f"{DATABRICKS_HOST}/api/2.1/jobs/runs/get"
    response = requests.get(
        url,
        headers=_headers(),
        params={"run_id": run_id},
        timeout=REQUEST_TIMEOUT_SECS,
    )
    response.raise_for_status()
    return response.json()


def _get_run_output(run_id):
    url = f"{DATABRICKS_HOST}/api/2.1/jobs/runs/get-output"
    response = requests.get(
        url,
        headers=_headers(),
        params={"run_id": run_id},
        timeout=REQUEST_TIMEOUT_SECS,
    )
    response.raise_for_status()
    return response.json()


def _extract_task_run_id(run_info):
    tasks = run_info.get("tasks", []) or []

    if tasks:
        first_task = tasks[0]
        task_run_id = first_task.get("run_id")
        if task_run_id:
            return task_run_id

    run_id = run_info.get("run_id")
    if run_id:
        return run_id

    raise ValueError("Could not determine Databricks task run id from run info")


def _wait_for_completion(run_id, max_wait_secs=MAX_WAIT_SECS):
    start = time.time()
    last_run_info = None

    while time.time() - start < max_wait_secs:
        run_info = _get_run(run_id)
        last_run_info = run_info

        state = run_info.get("state", {})
        life_cycle_state = state.get("life_cycle_state", "")
        result_state = state.get("result_state", "")
        state_message = state.get("state_message", "")

        if life_cycle_state in {"TERMINATED", "SKIPPED", "INTERNAL_ERROR"}:
            return run_info, life_cycle_state, result_state, state_message

        time.sleep(POLL_INTERVAL_SECS)

    return (
        last_run_info or {},
        "TIMEOUT",
        "",
        f"Run did not finish within {max_wait_secs} seconds",
    )


def _render_submit_success(parent_run_id, task_run_id, run_info, output_info):
    try:
        raw_result = output_info.get("notebook_output", {}).get("result", "{}")
        result = json.loads(raw_result)

        run_id = result.get("run_id", "-")
        batch_size = result.get("batch_size", "-")
        esi_ids = result.get("esi_ids", [])
        results = result.get("results", [])

        first_esi_id = esi_ids[0] if esi_ids else "-"
        final_price_per_mwh = "-"
        if results and isinstance(results, list):
            final_price_per_mwh = results[0].get("final_price_per_mwh", "-")

        return dbc.Card(
            dbc.CardBody(
                [
                    html.H4(
                        "Pricing Result",
                        style={
                            "fontWeight": "700",
                            "color": "#1f2d3d",
                            "marginBottom": "18px",
                        },
                    ),
                    dbc.Row(
                        [
                            dbc.Col(
                                dbc.Card(
                                    dbc.CardBody(
                                        [
                                            html.Div(
                                                "Run ID",
                                                style={
                                                    "fontSize": "13px",
                                                    "color": "#6c757d",
                                                    "marginBottom": "6px",
                                                },
                                            ),
                                            html.Div(
                                                str(run_id),
                                                style={
                                                    "fontWeight": "700",
                                                    "fontSize": "18px",
                                                    "wordBreak": "break-word",
                                                },
                                            ),
                                        ]
                                    ),
                                    style={
                                        "borderRadius": "14px",
                                        "border": "1px solid #dbe2ea",
                                        "backgroundColor": "#f8fafc",
                                    },
                                ),
                                md=6,
                                lg=3,
                                className="mb-3",
                            ),
                            dbc.Col(
                                dbc.Card(
                                    dbc.CardBody(
                                        [
                                            html.Div(
                                                "Batch Size",
                                                style={
                                                    "fontSize": "13px",
                                                    "color": "#6c757d",
                                                    "marginBottom": "6px",
                                                },
                                            ),
                                            html.Div(
                                                str(batch_size),
                                                style={
                                                    "fontWeight": "700",
                                                    "fontSize": "18px",
                                                },
                                            ),
                                        ]
                                    ),
                                    style={
                                        "borderRadius": "14px",
                                        "border": "1px solid #dbe2ea",
                                        "backgroundColor": "#f8fafc",
                                    },
                                ),
                                md=6,
                                lg=3,
                                className="mb-3",
                            ),
                            dbc.Col(
                                dbc.Card(
                                    dbc.CardBody(
                                        [
                                            html.Div(
                                                "ESI ID",
                                                style={
                                                    "fontSize": "13px",
                                                    "color": "#6c757d",
                                                    "marginBottom": "6px",
                                                },
                                            ),
                                            html.Div(
                                                str(first_esi_id),
                                                style={
                                                    "fontWeight": "700",
                                                    "fontSize": "18px",
                                                    "wordBreak": "break-word",
                                                },
                                            ),
                                        ]
                                    ),
                                    style={
                                        "borderRadius": "14px",
                                        "border": "1px solid #dbe2ea",
                                        "backgroundColor": "#f8fafc",
                                    },
                                ),
                                md=6,
                                lg=3,
                                className="mb-3",
                            ),
                            dbc.Col(
                                dbc.Card(
                                    dbc.CardBody(
                                        [
                                            html.Div(
                                                "Final Price / MWh",
                                                style={
                                                    "fontSize": "13px",
                                                    "color": "#6c757d",
                                                    "marginBottom": "6px",
                                                },
                                            ),
                                            html.Div(
                                                str(final_price_per_mwh),
                                                style={
                                                    "fontWeight": "700",
                                                    "fontSize": "18px",
                                                },
                                            ),
                                        ]
                                    ),
                                    style={
                                        "borderRadius": "14px",
                                        "border": "1px solid #dbe2ea",
                                        "backgroundColor": "#f8fafc",
                                    },
                                ),
                                md=6,
                                lg=3,
                                className="mb-3",
                            ),
                        ]
                    ),
                ]
            ),
            style={
                "borderRadius": "16px",
                "border": "1px solid #dbe2ea",
                "backgroundColor": "#ffffff",
            },
        )

    except Exception as e:
        return _render_error(
            "Could not parse Databricks notebook output",
            {"error": str(e), "output_info": output_info},
        )


def _render_selected_run_summary(run_id, avg_price, rows, cost_component_rows):
    cards = [
        dbc.Col(
            dbc.Card(
                dbc.CardBody(
                    [
                        html.Div(
                            "Selected Run ID",
                            style={
                                "fontSize": "13px",
                                "color": "#6c757d",
                                "marginBottom": "6px",
                            },
                        ),
                        html.Div(
                            str(run_id),
                            style={
                                "fontWeight": "700",
                                "fontSize": "18px",
                                "wordBreak": "break-word",
                            },
                        ),
                    ]
                ),
                style={
                    "borderRadius": "14px",
                    "border": "1px solid #dbe2ea",
                    "backgroundColor": "#f8fafc",
                },
            ),
            md=6,
            lg=3,
            className="mb-3",
        ),
        dbc.Col(
            dbc.Card(
                dbc.CardBody(
                    [
                        html.Div(
                            "Average Price / MWh",
                            style={
                                "fontSize": "13px",
                                "color": "#6c757d",
                                "marginBottom": "6px",
                            },
                        ),
                        html.Div(
                            "-" if avg_price is None else str(round(float(avg_price), 4)),
                            style={
                                "fontWeight": "700",
                                "fontSize": "18px",
                            },
                        ),
                    ]
                ),
                style={
                    "borderRadius": "14px",
                    "border": "1px solid #dbe2ea",
                    "backgroundColor": "#f8fafc",
                },
            ),
            md=6,
            lg=3,
            className="mb-3",
        ),
    ]

    for row in rows:
        cards.append(
            dbc.Col(
                dbc.Card(
                    dbc.CardBody(
                        [
                            html.Div(
                                f"ESI ID: {row['esi_id']}",
                                style={
                                    "fontSize": "13px",
                                    "color": "#6c757d",
                                    "marginBottom": "6px",
                                },
                            ),
                            html.Div(
                                "-" if row["final_price_per_mwh"] is None else str(round(float(row["final_price_per_mwh"]), 4)),
                                style={
                                    "fontWeight": "700",
                                    "fontSize": "18px",
                                },
                            ),
                            html.Div(
                                "Final Price / MWh",
                                style={
                                    "fontSize": "12px",
                                    "color": "#8a94a6",
                                    "marginTop": "6px",
                                },
                            ),
                        ]
                    ),
                    style={
                        "borderRadius": "14px",
                        "border": "1px solid #dbe2ea",
                        "backgroundColor": "#f8fafc",
                    },
                ),
                md=6,
                lg=3,
                className="mb-3",
            )
        )

    table_section = dbc.Alert(
        "No cost components found for this Run ID",
        color="light",
        className="mb-0",
    )

    if cost_component_rows:
        all_keys = list(cost_component_rows[0].keys())
        esi_columns = [
            k for k in all_keys
            if k not in {"cost_type", "run_id", "pct_of_total", "total_price"}
        ]
        ordered_column_ids = ["cost_type", "run_id", "pct_of_total"] + esi_columns + ["total_price"]
        columns = [{"name": col, "id": col} for col in ordered_column_ids]

        table_section = dash_table.DataTable(
            id="engine-cost-components-table",
            data=cost_component_rows,
            columns=columns,
            page_size=10,
            sort_action="native",
            filter_action="native",
            cell_selectable=True,
            active_cell=None,
            style_table={
                "overflowX": "auto",
                "border": "1px solid #dbe2ea",
                "borderRadius": "12px",
            },
            style_header={
                "backgroundColor": "#f1f5f9",
                "fontWeight": "700",
                "border": "1px solid #dbe2ea",
                "textAlign": "left",
            },
            style_cell={
                "padding": "10px",
                "fontSize": "14px",
                "textAlign": "left",
                "border": "1px solid #eef2f7",
                "whiteSpace": "normal",
                "height": "auto",
                "minWidth": "120px",
                "maxWidth": "300px",
            },
            style_data={
                "backgroundColor": "#ffffff",
                "color": "#1f2d3d",
            },
            style_data_conditional=[
                {
                    "if": {"column_id": col},
                    "cursor": "pointer",
                    "backgroundColor": "#f8fbff",
                }
                for col in esi_columns
            ],
        )

    return dbc.Card(
        dbc.CardBody(
            [
                html.H4(
                    "Run Pricing Summary",
                    style={
                        "fontWeight": "700",
                        "color": "#1f2d3d",
                        "marginBottom": "18px",
                    },
                ),
                dbc.Row(cards),
                html.Hr(),
                html.H5(
                    "Engine Cost Components",
                    style={
                        "fontWeight": "700",
                        "color": "#1f2d3d",
                        "marginBottom": "16px",
                    },
                ),
                table_section,
                html.Hr(),
                html.H5(
                    "Selected Bin Spine Details",
                    style={
                        "fontWeight": "700",
                        "color": "#1f2d3d",
                        "marginBottom": "16px",
                    },
                ),
                html.Div(
                    id="bin-spine-detail-container",
                    children=dbc.Alert(
                        "Select an ESI cell from the Engine Cost Components table to view bin spine details",
                        color="light",
                        className="mb-0",
                    ),
                ),
            ]
        ),
        style={
            "borderRadius": "16px",
            "border": "1px solid #dbe2ea",
            "backgroundColor": "#ffffff",
            "width": "100%",
        },
    )


def _render_bin_spine_table(data, run_id, cost_type, esi_id):
    if not data:
        return dbc.Alert(
            f"No bin spine details found for run_id={run_id}, cost_type={cost_type}, esi_id={esi_id}",
            color="light",
            className="mb-0",
        )

    fixed_cols = ["Date", "as_of_date", "cost_type", "load_zone", "curve_name"]
    dynamic_bin_cols = [
        col for col in data[0].keys()
        if col not in fixed_cols + ["total_price"]
    ]
    ordered_cols = fixed_cols + dynamic_bin_cols + ["total_price"]

    columns = [{"name": col, "id": col} for col in ordered_cols]

    return dbc.Card(
        dbc.CardBody(
            [
                html.Div(
                    f"Run ID: {run_id} | Cost Type: {cost_type} | ESI ID: {esi_id}",
                    style={
                        "fontWeight": "600",
                        "marginBottom": "12px",
                        "color": "#31475e",
                    },
                ),
                html.Div(
                    dash_table.DataTable(
                        id="bin-spine-details-table",
                        data=data,
                        columns=columns,
                        page_size=10,
                        sort_action="native",
                        filter_action="native",
                        style_table={
                            "width": "100%",
                            "minWidth": "100%",
                            "overflowX": "auto",
                            "display": "block",
                            "border": "1px solid #dbe2ea",
                            "borderRadius": "12px",
                        },
                        style_header={
                            "backgroundColor": "#f1f5f9",
                            "fontWeight": "700",
                            "border": "1px solid #dbe2ea",
                            "textAlign": "left",
                        },
                        style_cell={
                            "padding": "10px",
                            "fontSize": "14px",
                            "textAlign": "left",
                            "border": "1px solid #eef2f7",
                            "whiteSpace": "nowrap",
                            "minWidth": "140px",
                        },
                        style_data={
                            "backgroundColor": "#ffffff",
                            "color": "#1f2d3d",
                        },
                        fixed_rows={"headers": True},
                    ),
                    style={
                        "width": "100%",
                        "overflowX": "auto",
                    },
                ),
            ]
        ),
        style={
            "borderRadius": "14px",
            "border": "1px solid #dbe2ea",
            "backgroundColor": "#ffffff",
            "width": "100%",
        },
    )


def _render_error(message, details=None):
    children = [
        html.H4(
            "Pricing run failed",
            style={"fontWeight": "700", "color": "#842029", "marginBottom": "16px"},
        ),
        dbc.Alert(message, color="danger", className="mb-0"),
    ]

    if details:
        children.extend(
            [
                html.Hr(),
                html.Pre(
                    json.dumps(details, indent=2),
                    style={
                        "whiteSpace": "pre-wrap",
                        "wordBreak": "break-word",
                        "backgroundColor": "#fff5f5",
                        "border": "1px solid #f1c0c7",
                        "borderRadius": "12px",
                        "padding": "16px",
                        "marginBottom": "0",
                    },
                ),
            ]
        )

    return dbc.Card(
        dbc.CardBody(children),
        style={
            "borderRadius": "16px",
            "border": "1px solid #f1c0c7",
            "backgroundColor": "#fffafb",
        },
    )


def pricing_tab_callbacks(app):
    @app.callback(
        Output("select-run-id-dropdown", "options"),
        Input("select-run-id-dropdown", "id"),
    )
    def populate_run_ids(_):
        try:
            return fetch_run_ids()
        except Exception as e:
            print("Error populating run ids:", e)
            return []

    @app.callback(
        Output("select-esi-id-dropdown", "options"),
        Output("selected-run-summary-container", "children"),
        Input("select-run-id-dropdown", "value"),
        prevent_initial_call=False,
    )
    def update_run_selection(run_id):
        if not run_id:
            return [], dbc.Alert(
                "Select a Run ID to view pricing summary",
                color="light",
            )

        esi_options = fetch_esi_ids_for_run(run_id)
        summary = fetch_pricing_summary_for_run(run_id)
        cost_component_rows = fetch_cost_components_for_run(run_id)

        return (
            esi_options,
            _render_selected_run_summary(
                run_id=run_id,
                avg_price=summary["avg_price"],
                rows=summary["rows"],
                cost_component_rows=cost_component_rows,
            ),
        )

    @app.callback(
        Output("bin-spine-detail-container", "children"),
        Input("engine-cost-components-table", "active_cell"),
        State("engine-cost-components-table", "data"),
        prevent_initial_call=True,
    )
    def update_bin_spine_table(active_cell, table_data):
        if not active_cell or not table_data:
            return dbc.Alert(
                "Select an ESI cell from the Engine Cost Components table to view bin spine details",
                color="light",
                className="mb-0",
            )

        column_id = active_cell.get("column_id")
        row_index = active_cell.get("row")

        if column_id in {"cost_type", "run_id", "pct_of_total", "total_price"}:
            return dbc.Alert(
                "Please select an ESI ID column cell",
                color="light",
                className="mb-0",
            )

        if row_index is None or row_index >= len(table_data):
            return dbc.Alert(
                "Invalid table selection",
                color="warning",
                className="mb-0",
            )

        selected_row = table_data[row_index]
        run_id = selected_row.get("run_id")
        cost_type = selected_row.get("cost_type")
        esi_id = column_id

        bin_spine_rows = fetch_bin_spine_for_selection(run_id, cost_type, esi_id)

        return _render_bin_spine_table(
            data=bin_spine_rows,
            run_id=run_id,
            cost_type=cost_type,
            esi_id=esi_id,
        )

    @app.callback(
        Output("pricing-response-container", "children"),
        Input("pricing-submit-btn", "n_clicks"),
        State("pricing-esi-ids", "value"),
        State("pricing-as-of-date", "value"),
        State("pricing-from-delivery-date", "value"),
        State("pricing-to-delivery-date", "value"),
        State("pricing-options-checklist", "value"),
        prevent_initial_call=True,
    )
    def handle_pricing_submit(
        n_clicks,
        esi_text,
        asof,
        fdate,
        tdate,
        compute_delta_value,
    ):
        try:
            esi_text = (esi_text or "").strip()
            asof = (asof or "").strip()
            fdate = (fdate or "").strip()
            tdate = (tdate or "").strip()
            compute_delta_flag = True if "true" in (compute_delta_value or []) else False

            if not esi_text:
                return _render_error("ESI IDs are required")
            if not asof:
                return _render_error("As-of Date is required")
            if not fdate:
                return _render_error("From Delivery Date is required")
            if not tdate:
                return _render_error("To Delivery Date is required")

            delta_config = {
                "enabled": compute_delta_flag,
                "bump_type": "absolute",
                "bump_size": 1.0,
            }

            notebook_params = {
                "esi_ids": esi_text,
                "as_of_date": asof,
                "from_date": fdate,
                "to_date": tdate,
                "delta_config_json": json.dumps(delta_config),
            }

            run_response = _run_job(notebook_params)
            parent_run_id = run_response.get("run_id")
            if not parent_run_id:
                return _render_error("Databricks did not return a run_id", run_response)

            run_info, life_cycle_state, result_state, state_message = _wait_for_completion(parent_run_id)

            if life_cycle_state == "TIMEOUT":
                return _render_error(
                    f"Run started but did not finish in time. Parent run ID: {parent_run_id}. {state_message}",
                    run_info,
                )

            task_run_id = _extract_task_run_id(run_info)

            if result_state and result_state != "SUCCESS":
                output_info = None
                try:
                    output_info = _get_run_output(task_run_id)
                except Exception:
                    output_info = run_info

                return _render_error(
                    f"Run finished with state {result_state}. Parent run ID: {parent_run_id}. Task run ID: {task_run_id}. {state_message}",
                    output_info,
                )

            output_info = _get_run_output(task_run_id)
            return _render_submit_success(
                parent_run_id,
                task_run_id,
                run_info,
                output_info,
            )

        except requests.HTTPError as e:
            details = None
            try:
                details = e.response.json()
            except Exception:
                details = {"response_text": getattr(e.response, "text", str(e))}
            return _render_error("Databricks API request failed", details)

        except Exception as e:
            return _render_error(str(e))