import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import dash_bootstrap_components as dbc
from databricks import sql
from dash import html, dcc, Input, Output, State

DATABRICKS_TOKEN = "dapi40875bbc774e0e520b704b4874ce7053-2"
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
        print("Error fetching plot run ids:", e)
        return []


def fetch_plot_filter_options(run_id: str):
    if not run_id:
        return [], []

    safe_run_id = _sql_escape(run_id)

    try:
        connection = _get_sql_connection()
        cursor = connection.cursor()

        cursor.execute(f"""
            SELECT DISTINCT esi_id
            FROM main.default.engine_cost_component_bin_spine
            WHERE run_id = '{safe_run_id}'
            ORDER BY esi_id
        """)
        esi_rows = cursor.fetchall()

        cursor.execute(f"""
            SELECT DISTINCT cost_type
            FROM main.default.engine_cost_component_bin_spine
            WHERE run_id = '{safe_run_id}'
            ORDER BY cost_type
        """)
        component_rows = cursor.fetchall()

        cursor.close()
        connection.close()

        esi_options = [{"label": "ALL", "value": "ALL"}] + [
            {"label": str(r[0]), "value": str(r[0])} for r in esi_rows
        ]
        component_options = [{"label": "ALL", "value": "ALL"}] + [
            {"label": str(r[0]), "value": str(r[0])} for r in component_rows
        ]

        return esi_options, component_options

    except Exception as e:
        print("Error fetching plot filter options:", e)
        return [{"label": "ALL", "value": "ALL"}], [{"label": "ALL", "value": "ALL"}]


def fetch_bin_spine_data(run_id: str, esi_id: str, cost_type: str) -> pd.DataFrame:
    safe_run_id = _sql_escape(run_id)

    where_clauses = [f"run_id = '{safe_run_id}'"]

    if esi_id and esi_id != "ALL":
        where_clauses.append(f"esi_id = '{_sql_escape(esi_id)}'")

    if cost_type and cost_type != "ALL":
        where_clauses.append(f"cost_type = '{_sql_escape(cost_type)}'")

    where_sql = " AND ".join(where_clauses)

    query = f"""
        SELECT
            run_id,
            esi_id,
            cost_type,
            as_of_date,
            load_zone,
            curve_name,
            bin_start,
            bin_end,
            bin_label,
            price
        FROM main.default.engine_cost_component_bin_spine
        WHERE {where_sql}
        ORDER BY bin_start
    """

    connection = _get_sql_connection()
    cursor = connection.cursor()
    cursor.execute(query)
    rows = cursor.fetchall()
    columns = [desc[0] for desc in cursor.description]
    cursor.close()
    connection.close()

    df = pd.DataFrame(rows, columns=columns)
    if df.empty:
        return df

    df["bin_start"] = pd.to_datetime(df["bin_start"], errors="coerce")
    df["bin_end"] = pd.to_datetime(df["bin_end"], errors="coerce")
    df["Date"] = df["bin_start"].dt.date.astype(str)
    df["interval"] = df["bin_start"].dt.strftime("%H:%M")
    df["price"] = pd.to_numeric(df["price"], errors="coerce").fillna(0.0)

    return df


def _graph_card(title, fig, height: int = 450):
    return dbc.Card(
        dbc.CardBody(
            [
                html.H5(
                    title,
                    style={
                        "fontWeight": "700",
                        "color": "#1f2d3d",
                        "marginBottom": "12px",
                    },
                ),
                dcc.Graph(
                    figure=fig,
                    config={"displayModeBar": False},
                    style={"height": f"{height}px"},
                ),
            ]
        ),
        style={
            "borderRadius": "16px",
            "border": "1px solid #dbe2ea",
            "backgroundColor": "#ffffff",
        },
        className="mb-4",
    )


def build_plot_output(df: pd.DataFrame, run_id: str, esi_id: str, cost_type: str):
    if df.empty:
        return dbc.Alert(
            "No bin spine data found for the selected filters",
            color="light",
        )

    df = df.copy()
    sections = []

    # ---------------------------------------------------------
    # Normalize
    # ---------------------------------------------------------
    df["bin_start"] = pd.to_datetime(df["bin_start"], errors="coerce")
    df["bin_end"] = pd.to_datetime(df["bin_end"], errors="coerce")
    df["Date"] = df["bin_start"].dt.date.astype(str)
    df["interval"] = df["bin_start"].dt.strftime("%H:%M")
    df["price"] = pd.to_numeric(df["price"], errors="coerce").fillna(0.0)

    # ---------------------------------------------------------
    # Graph 1A: 3D Surface
    # Day x 15-min interval x price
    # Sum only within same day + interval across selected components
    # Never across different bins
    # ---------------------------------------------------------
    surface_df = (
        df.groupby(["Date", "interval"], as_index=False)["price"]
        .sum()
        .rename(columns={"price": "interval_price"})
    )

    pivot_surface = surface_df.pivot(
        index="interval",
        columns="Date",
        values="interval_price"
    ).fillna(0.0)

    fig_surface = go.Figure(
        data=[
            go.Surface(
                z=pivot_surface.values,
                x=list(pivot_surface.columns),
                y=list(pivot_surface.index),
                colorscale="Viridis",
                showscale=True,
            )
        ]
    )
    fig_surface.update_layout(
        scene=dict(
            xaxis_title="Day",
            yaxis_title="15-min Interval",
            zaxis_title="Price",
        ),
        margin=dict(l=10, r=10, t=10, b=10),
        paper_bgcolor="white",
    )

    sections.append(_graph_card("3D Surface: Day vs Interval vs Price", fig_surface, 650))

    # ---------------------------------------------------------
    # Graph 1B: Heatmap
    # Same data as 3D, easier to read
    # ---------------------------------------------------------
    fig_heatmap = px.imshow(
        pivot_surface.values,
        x=list(pivot_surface.columns),
        y=list(pivot_surface.index),
        color_continuous_scale="RdYlBu_r",
        aspect="auto",
    )
    fig_heatmap.update_layout(
        xaxis_title="Day",
        yaxis_title="15-min Interval",
        coloraxis_colorbar_title="Price",
        margin=dict(l=10, r=10, t=10, b=10),
        paper_bgcolor="white",
        plot_bgcolor="white",
    )

    sections.append(_graph_card("Heatmap: Price by Day & Interval", fig_heatmap, 700))

    # ---------------------------------------------------------
    # Graph 2: Component price across 15-min intervals for all days
    # Avg price by interval and component across days
    # ---------------------------------------------------------
    component_interval_df = (
        df.groupby(["interval", "cost_type"], as_index=False)["price"]
        .mean()
        .rename(columns={"price": "avg_price"})
    )

    fig_component = px.line(
        component_interval_df,
        x="interval",
        y="avg_price",
        color="cost_type",
        markers=True,
    )
    fig_component.update_layout(
        xaxis_title="15-min Interval",
        yaxis_title="Average Price Across Days",
        legend_title="Cost Component",
        margin=dict(l=20, r=20, t=10, b=20),
        paper_bgcolor="white",
        plot_bgcolor="white",
    )

    sections.append(
        _graph_card(
            "Component Price Across 15-min Intervals (Averaged Across Days)",
            fig_component,
            500,
        )
    )

    # ---------------------------------------------------------
    # Graph 3: Daily average price by component
    # Avg price by day and component
    # ---------------------------------------------------------
    daily_component_df = (
        df.groupby(["Date", "cost_type"], as_index=False)["price"]
        .mean()
        .rename(columns={"price": "avg_price"})
    )

    fig_daily_component = px.line(
        daily_component_df,
        x="Date",
        y="avg_price",
        color="cost_type",
        markers=True,
    )
    fig_daily_component.update_layout(
        xaxis_title="Day",
        yaxis_title="Average Price",
        legend_title="Cost Component",
        margin=dict(l=20, r=20, t=10, b=20),
        paper_bgcolor="white",
        plot_bgcolor="white",
    )

    sections.append(
        _graph_card(
            "Daily Average Price by Cost Component",
            fig_daily_component,
            500,
        )
    )

    # ---------------------------------------------------------
    # Graph 4: Stacked daily bar
    # y-axis = avg price
    # x-axis = day
    # segments = avg individual component price for that day
    # largest component placed at the bottom of the bar
    # ---------------------------------------------------------
    stacked_daily_df = (
        df.groupby(["Date", "cost_type"], as_index=False)["price"]
        .mean()
        .rename(columns={"price": "avg_price"})
    )

    # Sort components within each day so the largest segment is drawn first (bottom)
    stacked_daily_df["rank_in_day"] = (
        stacked_daily_df.groupby("Date")["avg_price"]
        .rank(method="first", ascending=False)
    )

    stacked_daily_df = stacked_daily_df.sort_values(
        ["Date", "rank_in_day", "cost_type"],
        ascending=[True, True, True]
    )

    component_order = (
        stacked_daily_df.sort_values(["Date", "rank_in_day"])
        ["cost_type"]
        .drop_duplicates()
        .tolist()
    )

    fig_stacked = px.bar(
        stacked_daily_df,
        x="Date",
        y="avg_price",
        color="cost_type",
        category_orders={"cost_type": component_order},
    )

    fig_stacked.update_layout(
        barmode="stack",
        xaxis_title="Day",
        yaxis_title="Average Price",
        legend_title="Cost Component",
        margin=dict(l=20, r=20, t=10, b=20),
        paper_bgcolor="white",
        plot_bgcolor="white",
    )

    sections.append(
        _graph_card(
            "Daily Average Price Split by Cost Component",
            fig_stacked,
            550,
        )
    )

    return html.Div(sections)

layout = html.Div(
    [
        dbc.Card(
            [
                dbc.CardBody(
                    [
                        html.Div(
                            [
                                html.H2(
                                    "ERCOT C&I Plot Explorer",
                                    style={
                                        "fontWeight": "700",
                                        "fontSize": "36px",
                                        "color": "#1f2d3d",
                                        "marginBottom": "6px",
                                    },
                                ),
                                html.P(
                                    "Explore day vs interval pricing trends from the bins table",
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
                                        dbc.Label("Run ID", style={"fontWeight": "600"}),
                                        dcc.Dropdown(
                                            id="plot-run-id-dropdown",
                                            options=[],
                                            placeholder="Select Run ID",
                                        ),
                                    ],
                                    md=4,
                                    className="mb-3",
                                ),
                                dbc.Col(
                                    [
                                        dbc.Label("ESI ID", style={"fontWeight": "600"}),
                                        dcc.Dropdown(
                                            id="plot-esi-id-dropdown",
                                            options=[],
                                            placeholder="Select ESI ID",
                                        ),
                                    ],
                                    md=4,
                                    className="mb-3",
                                ),
                                dbc.Col(
                                    [
                                        dbc.Label("Cost Component", style={"fontWeight": "600"}),
                                        dcc.Dropdown(
                                            id="plot-cost-component-dropdown",
                                            options=[],
                                            placeholder="Select Cost Component",
                                        ),
                                    ],
                                    md=4,
                                    className="mb-3",
                                ),
                            ]
                        ),

                        html.Div(
                            dbc.Button(
                                "Plot",
                                id="plot-generate-btn",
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
                            id="plot-loading",
                            type="default",
                            children=html.Div(
                                id="plot-output-container",
                                children=dbc.Alert(
                                    "Select filters and click Plot",
                                    color="light",
                                ),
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


def plot_tab_callbacks(app):
    @app.callback(
        Output("plot-run-id-dropdown", "options"),
        Input("plot-run-id-dropdown", "id"),
    )
    def populate_plot_run_ids(_):
        return fetch_run_ids()

    @app.callback(
        Output("plot-esi-id-dropdown", "options"),
        Output("plot-cost-component-dropdown", "options"),
        Output("plot-esi-id-dropdown", "value"),
        Output("plot-cost-component-dropdown", "value"),
        Input("plot-run-id-dropdown", "value"),
    )
    def populate_plot_filters(run_id):
        if not run_id:
            return [], [], None, None

        esi_options, component_options = fetch_plot_filter_options(run_id)
        return esi_options, component_options, "ALL", "ALL"

    @app.callback(
        Output("plot-output-container", "children"),
        Input("plot-generate-btn", "n_clicks"),
        State("plot-run-id-dropdown", "value"),
        State("plot-esi-id-dropdown", "value"),
        State("plot-cost-component-dropdown", "value"),
        prevent_initial_call=True,
    )
    def generate_plots(n_clicks, run_id, esi_id, cost_type):
        if not run_id:
            return dbc.Alert("Please select a Run ID", color="warning")

        esi_id = esi_id or "ALL"
        cost_type = cost_type or "ALL"

        try:
            df = fetch_bin_spine_data(run_id, esi_id, cost_type)
            return build_plot_output(df, run_id, esi_id, cost_type)
        except Exception as e:
            return dbc.Alert(f"Could not generate plots: {str(e)}", color="danger")