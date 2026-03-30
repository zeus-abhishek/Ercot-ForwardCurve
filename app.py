import dash
import dash_bootstrap_components as dbc
from dash import html, dcc, Input, Output

from tabs.pricing_tab import layout as layout_pricing_tab, pricing_tab_callbacks
from tabs.plot_tab import layout as layout_plot_tab, plot_tab_callbacks
from tabs.contract_management_tab import (
    layout as layout_contract_management_tab,
    contract_management_tab_callbacks,
)
from tabs.crud_tab import crud_surface, register_crud_callbacks


app = dash.Dash(
    __name__,
    external_stylesheets=[dbc.themes.BOOTSTRAP, dbc.icons.BOOTSTRAP],
    suppress_callback_exceptions=True,
)

app.title = "Pricing Dashboard"


app.layout = html.Div(
    [
        html.Div(
            [
                html.Div(
                    [
                        html.Img(
                            src="/assets/logo.svg",
                            style={
                                "width": "220px",
                                "maxWidth": "100%",
                                "height": "auto",
                                "display": "block",
                                "margin": "0 auto",
                            },
                        ),
                        html.H4(
                            "Pricing Dashboard",
                            style={
                                "textAlign": "center",
                                "fontWeight": "500",
                                "fontSize": "18px",
                                "color": "#4c7ff7",
                                "marginTop": "14px",
                                "marginBottom": "24px",
                            },
                        ),
                    ]
                ),
                dcc.Tabs(
                    id="tabs",
                    value="pricing_tab",
                    vertical=True,
                    children=[
                        dcc.Tab(label="Pricing", value="pricing_tab"),
                        dcc.Tab(label="Plot", value="plot_tab"),
                        dcc.Tab(label="Contract Management", value="contract_management_tab"),
                        dcc.Tab(label="View/Edit Tables", value="view_edit_tables_tab"),
                    ],
                    style={
                        "width": "100%",
                        "backgroundColor": "#ffffff",
                        "border": "1px solid #d9d9d9",
                        "borderRadius": "10px",
                        "padding": "8px",
                    },
                    parent_style={"width": "100%"},
                    colors={
                        "border": "#d9d9d9",
                        "primary": "#0d6efd",
                        "background": "#ffffff",
                    },
                    className="custom-tabs",
                ),
            ],
            style={
                "width": "260px",
                "minWidth": "260px",
                "backgroundColor": "#f8f9fb",
                "padding": "24px 16px",
                "borderRight": "1px solid #dde2e8",
                "height": "100vh",
                "position": "sticky",
                "top": "0",
                "alignSelf": "start",
            },
        ),
        html.Div(
            id="tab-content",
            style={
                "flex": "1",
                "padding": "24px 28px",
                "minWidth": "0",
                "width": "100%",
                "backgroundColor": "#f6f8fb",
                "minHeight": "100vh",
            },
        ),
    ],
    style={
        "display": "flex",
        "width": "100%",
        "minHeight": "100vh",
        "backgroundColor": "#f6f8fb",
        "margin": "0",
        "padding": "0",
    },
)


@app.callback(
    Output("tab-content", "children"),
    Input("tabs", "value"),
)
def render_tab_content(tab):
    if tab == "pricing_tab":
        return layout_pricing_tab
    elif tab == "plot_tab":
        return layout_plot_tab
    elif tab == "contract_management_tab":
        return layout_contract_management_tab
    elif tab == "view_edit_tables_tab":
        return crud_surface()

    return layout_pricing_tab


pricing_tab_callbacks(app)
plot_tab_callbacks(app)
contract_management_tab_callbacks(app)
register_crud_callbacks(app)


if __name__ == "__main__":
    app.run(
        debug=False,
        host="0.0.0.0",
        port=80,
    )