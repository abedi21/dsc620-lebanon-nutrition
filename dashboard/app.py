"""Dash dashboard: sugar and salt of packaged foods in Lebanon, France and the US.

    python dashboard/app.py          then open http://127.0.0.1:8050

Reads the latest snapshot of the warehouse (read-only) once at start-up; restart
it after a pipeline run to see new data.

Three charts and three callbacks:
  1. Median sugar or salt per category and market       <- nutrient, markets, "hide small" switch
  2. Distribution in one category, product by product   <- category, nutrient, markets
  3. Nutri-Score mix in that category (Lebanon, France) <- category
  Clicking a bar of chart 1 selects its category for charts 2 and 3 (second callback).
Below them: the Lebanese products with the most sugar or salt in that category,
the sample sizes (a market and category with fewer than MIN_SAMPLE products is
hatched and labelled "too few", never compared as if it were solid), and the
results of the last data tests and run.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))   # so "src" imports work

import duckdb                                  # noqa: E402
import pandas as pd                            # noqa: E402
import plotly.graph_objects as go              # noqa: E402
from dash import Dash, Input, Output, dash_table, dcc, html   # noqa: E402

from src import config                         # noqa: E402

# Categorical slots 1-3 of the validated reference palette: one colour per market, fixed.
MARKETS = {"LB": ("Lebanon", "#2a78d6"), "FR": ("France", "#eb6834"), "US": ("United States", "#1baf7a")}
NUTRIENTS = {"sugars_100g": "Sugar", "salt_100g": "Salt"}
# Official Nutri-Score colours; the letter is always written on the segment too.
NUTRISCORE = {"a": "#038141", "b": "#85bb2f", "c": "#fecb02", "d": "#ee8100", "e": "#e63e11"}
INK, MUTED, GRID, SURFACE = "#0b0b0b", "#52514e", "#e7e6e2", "#fcfcfb"
STATUS = {"pass": "#e5f4e4", "quarantined": "#f0efec", "warn": "#f9eeda", "FAIL": "#fbebeb"}


# ---------------------------------------------------------------------------- data
def load_data(path=None) -> dict:
    """Everything the dashboard shows, read once from the warehouse."""
    con = duckdb.connect(str(path or config.WAREHOUSE), read_only=True)
    try:
        facts = con.execute("""
            SELECT f.market_key, f.category_key, c.label AS category, c.priority,
                   p.product_name, p.brand, p.barcode, f.sugars_100g, f.salt_100g,
                   f.nutriscore_grade, f.salt_from_sodium
            FROM mart.fact_nutrition f
            JOIN mart.dim_product p USING (product_key)
            JOIN mart.dim_category c USING (category_key)
            WHERE f.snapshot_date_key = (SELECT max(snapshot_date_key) FROM mart.fact_nutrition)
        """).df()
        snapshot = con.execute("""SELECT max(d.date) FROM mart.fact_nutrition f
                                  JOIN mart.dim_date d ON d.date_key = f.snapshot_date_key""").fetchone()[0]
        tables = {r[0] for r in con.execute("""SELECT table_name FROM information_schema.tables
                                               WHERE table_schema = 'mart'""").fetchall()}
        tests = con.execute("""
            SELECT test, severity, status, rows, rule FROM mart.data_test_results
            WHERE run_id = (SELECT max(run_id) FROM mart.data_test_results)
            ORDER BY CASE severity WHEN 'stop' THEN 1 WHEN 'quarantine' THEN 2 ELSE 3 END, test
        """).df() if "data_test_results" in tables else pd.DataFrame()
        runs = con.execute("""
            SELECT step, status, rows, strftime(started_at, '%Y-%m-%d %H:%M') AS started_utc,
                   round(epoch(finished_at - started_at)) AS seconds
            FROM mart.run_log
            WHERE run_id = (SELECT max(run_id) FROM mart.run_log WHERE step = 'load')   -- last full run
            ORDER BY started_at
        """).df() if "run_log" in tables else pd.DataFrame()
    finally:
        con.close()
    return {"facts": facts, "snapshot": snapshot, "tests": tests, "runs": runs}


def summary(facts: pd.DataFrame, nutrient: str) -> pd.DataFrame:
    """Median, quartiles and sample size per market and category for one nutrient."""
    values = facts.dropna(subset=[nutrient])
    out = (values.groupby(["market_key", "category_key", "category", "priority"])[nutrient]
           .agg(n="count", median="median", q1=lambda s: s.quantile(0.25), q3=lambda s: s.quantile(0.75))
           .reset_index())
    out["enough"] = out["n"] >= config.MIN_SAMPLE
    return out


def sample_sizes(facts: pd.DataFrame) -> pd.DataFrame:
    """Products with both sugar and salt, per category (rows) and market (columns)."""
    both = facts.dropna(subset=["sugars_100g", "salt_100g"])
    table = (both.groupby(["priority", "category", "market_key"]).size().unstack("market_key")
             .reindex(columns=list(MARKETS)).fillna(0).astype(int).reset_index()
             .sort_values("priority").drop(columns="priority"))
    return table


def _layout(fig, title, height):
    fig.update_layout(
        title=dict(text=title, font=dict(size=15, color=INK), x=0, xanchor="left",
                   y=1, yref="container", yanchor="top", pad=dict(t=12)),
        height=height, margin=dict(l=10, r=20, t=88, b=40), plot_bgcolor=SURFACE,
        paper_bgcolor=SURFACE, font=dict(family="system-ui, sans-serif", size=12, color=MUTED),
        legend=dict(orientation="h", y=1.02, yanchor="bottom", x=0, title=None),
        hoverlabel=dict(bgcolor="white", font_color=INK))
    fig.update_xaxes(gridcolor=GRID, zeroline=False)
    fig.update_yaxes(gridcolor=GRID, zeroline=False)
    return fig


# -------------------------------------------------------------------------- charts
def overview_figure(facts, nutrient="sugars_100g", markets=("LB", "FR", "US"), hide_small=False):
    """Chart 1: median per category, one bar per market; too-small samples hatched and labelled."""
    s = summary(facts, nutrient)
    s = s[s["market_key"].isin(markets)]
    if hide_small:
        solid = s[(s["market_key"] == "LB") & s["enough"]]["category_key"]
        s = s[s["category_key"].isin(solid)]
    lebanon = s[s["market_key"] == "LB"].set_index("category")["median"]
    order = sorted(s["category"].unique(), key=lambda c: (pd.isna(lebanon.get(c)), lebanon.get(c, 0)))
    fig = go.Figure()
    # Added last-to-first so Lebanon sits at the top of each group; the legend is reversed back.
    for key in [m for m in reversed(list(MARKETS)) if m in markets]:
        name, color = MARKETS[key]
        d = s[s["market_key"] == key].set_index("category").reindex(order).reset_index()
        small = ~d["enough"].fillna(False).astype(bool)
        fig.add_bar(
            y=d["category"], x=d["median"], name=name, orientation="h", marker_color=color,
            marker_pattern_shape=["/" if x else "" for x in small],
            marker_opacity=[0.45 if x else 1 for x in small],
            text=[f"too few (n={int(n)})" if sm and pd.notna(n) else "" for sm, n in zip(small, d["n"])],
            textposition="outside", textfont=dict(color=MUTED, size=11),
            customdata=d[["n", "q1", "q3", "category_key"]].values,
            hovertemplate=(f"<b>{name}</b> · %{{y}}<br>median %{{x:.2f}} g per 100 g"
                           "<br>middle half %{customdata[1]:.2f} to %{customdata[2]:.2f} g"
                           "<br>%{customdata[0]} products<extra></extra>"))
    label = NUTRIENTS[nutrient].lower()
    fig.update_layout(barmode="group", bargap=0.25, bargroupgap=0.08, legend_traceorder="reversed")
    fig.update_xaxes(title=f"median {label}, g per 100 g", rangemode="tozero")
    return _layout(fig, f"Median {label} per 100 g, by category  ·  click a bar to explore it",
                   height=120 + 70 * max(len(order), 1))


def distribution_figure(facts, category_key, nutrient="sugars_100g", markets=("LB", "FR", "US")):
    """Chart 2: every product's value in one category; Lebanon's products drawn one by one."""
    d = facts[(facts["category_key"] == category_key) & facts[nutrient].notna()]
    label = NUTRIENTS[nutrient].lower()
    fig = go.Figure()
    for key in [m for m in MARKETS if m in markets]:
        name, color = MARKETS[key]
        m = d[d["market_key"] == key]
        if m.empty:
            continue
        flag = "" if len(m) >= config.MIN_SAMPLE else " · too few"
        hover = (m["product_name"].fillna("(no name)") + " · " + m["brand"].fillna("no brand")).tolist()
        fig.add_box(
            x=m[nutrient], name=f"{name} (n={len(m)}{flag})", marker_color=color, line_color=color,
            boxpoints="all" if key == "LB" else False, jitter=0.4, pointpos=-1.8,
            marker=dict(size=8, opacity=0.8, line=dict(width=2, color=SURFACE)),
            hovertext=hover if key == "LB" else None, orientation="h",
            hovertemplate="%{hovertext}<br>%{x:.2f} g per 100 g<extra></extra>" if key == "LB" else None)
    cat = d["category"].iloc[0] if len(d) else category_key
    fig.update_xaxes(title=f"{label}, g per 100 g", rangemode="tozero")
    fig.update_layout(showlegend=False)
    return _layout(fig, f"{cat}: {label} of every product (Lebanon: one dot per product)", height=360)


def nutriscore_figure(facts, category_key):
    """Chart 3: share of each Nutri-Score grade, Lebanon and France (USDA has no Nutri-Score)."""
    d = facts[(facts["category_key"] == category_key) & facts["nutriscore_grade"].notna()]
    fig = go.Figure()
    rows = []
    for key in ["LB", "FR"]:
        m = d[d["market_key"] == key]
        if len(m):
            rows.append((key, m["nutriscore_grade"].value_counts(normalize=True), len(m)))
    labels = [f"{MARKETS[k][0]} (n={n})" for k, _, n in rows]
    for grade, color in NUTRISCORE.items():
        shares = [float(s.get(grade, 0)) for _, s, _ in rows]
        fig.add_bar(y=labels, x=shares, name=grade.upper(), orientation="h", marker_color=color,
                    marker_line=dict(width=2, color=SURFACE),
                    text=[grade.upper() if v >= 0.06 else "" for v in shares], textposition="inside",
                    insidetextanchor="middle", textfont=dict(color="white" if grade in "ade" else INK),
                    hovertemplate=f"Nutri-Score {grade.upper()}: %{{x:.0%}} of %{{y}}<extra></extra>")
    fig.update_layout(barmode="stack", legend_traceorder="normal")
    fig.update_xaxes(tickformat=".0%", range=[0, 1], title="share of products with a Nutri-Score")
    cat = facts.loc[facts["category_key"] == category_key, "category"]
    title = f"{cat.iloc[0] if len(cat) else category_key}: Nutri-Score, A (best) to E"
    if not rows:
        fig.add_annotation(text="No Nutri-Score in this category", showarrow=False, x=0.5, y=0.5,
                           xref="paper", yref="paper", font=dict(color=MUTED))
    fig.add_annotation(text="US: USDA data has no Nutri-Score", showarrow=False, x=1, y=-0.32,
                       xref="paper", yref="paper", xanchor="right", font=dict(size=11, color=MUTED))
    return _layout(fig, title, height=260)


def top_products(facts, category_key, nutrient="sugars_100g", n=10) -> list[dict]:
    """The Lebanese products with the most sugar or salt in one category."""
    d = facts[(facts["category_key"] == category_key) & (facts["market_key"] == "LB")]
    d = d.dropna(subset=[nutrient]).sort_values(nutrient, ascending=False).head(n)
    def text(value, empty=""):
        return value if isinstance(value, str) and value.strip() else empty
    return [{"product": text(r.product_name, "(no name)"), "brand": text(r.brand), "barcode": r.barcode,
             "value": round(float(getattr(r, nutrient)), 2),
             "nutriscore": (r.nutriscore_grade or "").upper()} for r in d.itertuples()]


# -------------------------------------------------------------------------- layout
def _stat(value, label):
    return html.Div([html.Div(value, style={"fontSize": "26px", "fontWeight": 600, "color": INK}),
                     html.Div(label, style={"fontSize": "12px", "color": MUTED})],
                    style={"padding": "10px 16px", "background": "white", "borderRadius": "8px",
                           "border": f"1px solid {GRID}", "minWidth": "160px"})


def _table(df, table_id, status_column=None, small_columns=()):
    styles = [{"if": {"filter_query": f'{{{status_column}}} = "{k}"'}, "backgroundColor": v}
              for k, v in STATUS.items()] if status_column else []
    styles += [{"if": {"filter_query": f"{{{c}}} < {config.MIN_SAMPLE}", "column_id": c},
                "backgroundColor": STATUS["warn"], "fontStyle": "italic"} for c in small_columns]
    return dash_table.DataTable(
        id=table_id, data=df.to_dict("records"), columns=[{"name": c, "id": c} for c in df.columns],
        style_cell={"fontFamily": "system-ui, sans-serif", "fontSize": "13px", "padding": "6px",
                    "textAlign": "left", "border": f"1px solid {GRID}"},
        style_header={"fontWeight": 600, "backgroundColor": "#f4f4f2"},
        style_table={"overflowX": "auto"},
        style_data={"whiteSpace": "normal", "height": "auto"},
        style_cell_conditional=[{"if": {"column_id": "rule"}, "width": "48%"}],
        style_data_conditional=styles, sort_action="native", page_size=20)


def create_app(data: dict) -> Dash:
    facts = data["facts"]
    lebanon = facts[facts["market_key"] == "LB"]
    sizes = sample_sizes(facts)
    solid_lb = int((sizes["LB"] >= config.MIN_SAMPLE).sum()) if "LB" in sizes else 0
    categories = (facts[["category_key", "category", "priority"]].drop_duplicates()
                  .sort_values("priority"))
    first = categories["category_key"].iloc[0] if len(categories) else None
    sizes_shown = sizes.rename(columns={k: v[0] for k, v in MARKETS.items()})

    app = Dash(__name__, title="Packaged foods: Lebanon, France, US")
    filter_style = {"display": "flex", "gap": "28px", "alignItems": "center", "flexWrap": "wrap",
                    "padding": "12px 16px", "background": "white", "borderRadius": "8px",
                    "border": f"1px solid {GRID}", "margin": "12px 0"}
    app.layout = html.Div(style={"maxWidth": "1180px", "margin": "0 auto", "padding": "20px",
                                 "fontFamily": "system-ui, sans-serif", "background": SURFACE,
                                 "color": INK}, children=[
        html.H2("Sugar and salt in packaged foods sold in Lebanon, compared with France and the US",
                style={"marginBottom": "4px"}),
        html.Div(f"Open Food Facts (export + API) and USDA FoodData Central · snapshot of "
                 f"{data['snapshot']} · values per 100 g · a market and category below "
                 f"{config.MIN_SAMPLE} products is shown as too few, not compared",
                 style={"color": MUTED, "fontSize": "13px"}),
        html.Div(style={"display": "flex", "gap": "12px", "margin": "14px 0", "flexWrap": "wrap"}, children=[
            _stat(f"{len(lebanon):,}", "Lebanese products in the 8 categories"),
            _stat(f"{solid_lb} of {len(sizes)}", f"categories with ≥ {config.MIN_SAMPLE} Lebanese products"),
            _stat(f"{(facts['market_key'] == 'FR').sum():,}", "French products"),
            _stat(f"{(facts['market_key'] == 'US').sum():,}", "US branded foods"),
        ]),
        html.Div(style=filter_style, children=[
            html.Div([html.B("Nutrient "), dcc.RadioItems(
                id="nutrient", value="sugars_100g", inline=True, inputStyle={"marginRight": "4px"},
                labelStyle={"marginRight": "14px"},
                options=[{"label": v, "value": k} for k, v in NUTRIENTS.items()])]),
            html.Div([html.B("Markets "), dcc.Checklist(
                id="markets", value=list(MARKETS), inline=True, inputStyle={"marginRight": "4px"},
                labelStyle={"marginRight": "14px"},
                options=[{"label": v[0], "value": k} for k, v in MARKETS.items()])]),
            dcc.Checklist(id="hide-small", value=[], inputStyle={"marginRight": "4px"},
                          options=[{"label": f"Only categories with ≥ {config.MIN_SAMPLE} Lebanese products",
                                    "value": "hide"}]),
        ]),
        dcc.Graph(id="overview", config={"displayModeBar": False}),
        html.Div(style=filter_style, children=[
            html.B("Category "),
            dcc.Dropdown(id="category", value=first, clearable=False, style={"width": "360px"},
                         options=[{"label": r.category, "value": r.category_key}
                                  for r in categories.itertuples()]),
        ]),
        html.Div(style={"display": "grid", "gridTemplateColumns": "1fr", "gap": "8px"}, children=[
            dcc.Graph(id="distribution", config={"displayModeBar": False}),
            dcc.Graph(id="nutriscore", config={"displayModeBar": False}),
        ]),
        html.H4(id="top-title", style={"marginBottom": "6px"}),
        dash_table.DataTable(
            id="top-products", columns=[{"name": n, "id": i} for i, n in [
                ("product", "Product"), ("brand", "Brand"), ("barcode", "Barcode"),
                ("value", "g per 100 g"), ("nutriscore", "Nutri-Score")]],
            style_cell={"fontFamily": "system-ui, sans-serif", "fontSize": "13px", "padding": "6px",
                        "textAlign": "left", "border": f"1px solid {GRID}"},
            style_header={"fontWeight": 600, "backgroundColor": "#f4f4f2"}),
        html.H3("Data behind the charts", style={"marginTop": "32px"}),
        html.H4("Products with both sugar and salt, per category and market"),
        _table(sizes_shown, "sizes", small_columns=[v[0] for v in MARKETS.values()]),
        html.H4("Data tests of the last run"),
        _table(data["tests"], "tests", status_column="status") if len(data["tests"]) else
        html.Div("No data test results yet: run python run_pipeline.py"),
        html.H4("Last full pipeline run (times in UTC)"),
        _table(data["runs"], "runs", status_column="status") if len(data["runs"]) else html.Div(),
    ])

    @app.callback(Output("overview", "figure"),
                  Input("nutrient", "value"), Input("markets", "value"), Input("hide-small", "value"))
    def update_overview(nutrient, markets, hide_small):
        return overview_figure(facts, nutrient, markets or [], "hide" in (hide_small or []))

    @app.callback(Output("category", "value"), Input("overview", "clickData"),
                  prevent_initial_call=True)
    def select_category(click):
        return click["points"][0]["customdata"][3]

    @app.callback(Output("distribution", "figure"), Output("nutriscore", "figure"),
                  Output("top-products", "data"), Output("top-title", "children"),
                  Input("category", "value"), Input("nutrient", "value"), Input("markets", "value"))
    def update_detail(category_key, nutrient, markets):
        label = NUTRIENTS[nutrient].lower()
        return (distribution_figure(facts, category_key, nutrient, markets or []),
                nutriscore_figure(facts, category_key),
                top_products(facts, category_key, nutrient),
                f"Lebanese products with the most {label} in this category")

    return app


if __name__ == "__main__":
    create_app(load_data()).run(debug=False)
