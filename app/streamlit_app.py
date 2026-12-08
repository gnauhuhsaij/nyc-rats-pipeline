"""NYC Rats: do complaints track the weather, and do they track actual rats?

Reads only the dbt MARTS tables in Snowflake:
  - MARTS.FCT_DAILY_COMPLAINTS_WEATHER  (one row per day)
  - MARTS.FCT_ZIP_MONTH                 (one row per ZIP x month)

Run from the repo root:  python -m streamlit run app/streamlit_app.py
Credentials come from the same .env file the extract scripts use.
Theme lives in .streamlit/config.toml.
"""

import os
from pathlib import Path

import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import snowflake.connector
import streamlit as st
from dotenv import load_dotenv
from plotly.subplots import make_subplots

REPO_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(REPO_ROOT / ".env")

st.set_page_config(page_title="NYC Rats", page_icon="🐀", layout="wide",
                   initial_sidebar_state="collapsed")

MAX_LAG = 21
BOROUGHS = ["MANHATTAN", "BROOKLYN", "QUEENS", "BRONX", "STATEN ISLAND"]
# One fixed color per borough so every chart matches.
BOROUGH_COLORS = {
    "Manhattan": "#2F5D8A",
    "Brooklyn": "#C2410C",
    "Queens": "#3F7D4E",
    "Bronx": "#B4436C",
    "Staten Island": "#8A6D3B",
}
BOROUGH_ORDER = {"borough_name": list(BOROUGH_COLORS)}
INK = "#1F2933"
ACCENT = "#C2410C"
MUTED = "#D9D2C5"

st.markdown(
    """
    <style>
      .block-container {padding-top: 2.2rem; padding-bottom: 3rem; max-width: 1240px;}
      .eyebrow {text-transform: uppercase; letter-spacing: .12em; font-size: .75rem;
                font-weight: 600; color: #C2410C; margin-bottom: .35rem;}
      .hero h1 {font-size: 2.35rem; line-height: 1.15; margin: 0 0 .5rem 0; padding: 0;}
      .hero p {color: #52606D; font-size: 1.02rem; max-width: 760px; margin: 0;}
      .pill {display: inline-block; padding: .3rem .75rem; border-radius: 999px;
             background: #F1ECE4; color: #52606D; font-size: .8rem; margin-top: .4rem;}
      .pill b {color: #1F2933;}
      .finding {height: 100%; padding: 1rem 1.1rem; border-radius: 12px;
                background: #FFFFFF; border: 1px solid #E6DFD3;}
      .finding .num {font-size: 1.9rem; font-weight: 700; color: #C2410C; line-height: 1.1;}
      .finding .head {font-weight: 600; margin: .35rem 0 .25rem 0; color: #1F2933;}
      .finding .body {color: #52606D; font-size: .9rem; line-height: 1.45;}
      div[data-testid="stMetric"] {background: #FFFFFF; border: 1px solid #E6DFD3;
                                   border-radius: 12px; padding: .9rem 1.1rem;}
      div[data-testid="stMetricLabel"] p {color: #52606D;}
      .section-note {color: #52606D; font-size: .95rem; margin: -.25rem 0 1rem 0;}
      .explore-title {font-size: 1.35rem; font-weight: 700; color: #1F2933; margin: 0;}
      .explore-sub {color: #52606D; font-size: .95rem; margin: .2rem 0 .8rem 0;}
      /* Tabs as large, card-like buttons so all four views are obvious */
      div[data-baseweb="tab-list"] {gap: .6rem; border-bottom: none; flex-wrap: wrap;}
      div[data-baseweb="tab-highlight"], div[data-baseweb="tab-border"] {display: none;}
      button[data-baseweb="tab"] {
          flex: 1 1 0; min-width: 180px; height: auto; padding: .85rem 1rem;
          background: #FFFFFF; border: 1.5px solid #E6DFD3; border-radius: 12px;
          justify-content: flex-start; text-align: left;
          transition: border-color .15s, background .15s;
      }
      button[data-baseweb="tab"]:hover {border-color: #C2410C;}
      button[data-baseweb="tab"] p {font-size: 1rem; font-weight: 600; color: #1F2933;
                                    white-space: pre-line; line-height: 1.35;}
      button[data-baseweb="tab"][aria-selected="true"] {background: #C2410C; border-color: #C2410C;}
      button[data-baseweb="tab"][aria-selected="true"] p {color: #FFFFFF;}
      div[data-testid="stTabs"] div[role="tabpanel"] {padding-top: 1.2rem;}
    </style>
    """,
    unsafe_allow_html=True,
)


# ---------------------------------------------------------------------------
# Data access
# ---------------------------------------------------------------------------

@st.cache_resource
def get_connection():
    return snowflake.connector.connect(
        account=os.getenv("SNOWFLAKE_ACCOUNT"),
        user=os.getenv("SNOWFLAKE_USER"),
        private_key_file=os.getenv("SNOWFLAKE_PRIVATE_KEY_PATH"),
        authenticator="SNOWFLAKE_JWT",
        role=os.getenv("SNOWFLAKE_ROLE"),
        warehouse=os.getenv("SNOWFLAKE_WAREHOUSE"),
        database=os.getenv("SNOWFLAKE_DATABASE"),
    )


@st.cache_data(ttl=3600, show_spinner="Querying Snowflake...")
def run_query(sql):
    with get_connection().cursor() as cur:
        cur.execute(sql)
        df = cur.fetch_pandas_all()
    df.columns = [c.lower() for c in df.columns]
    return df


def load_daily():
    df = run_query("""
        SELECT complaint_date, complaint_count, complaints_7day_avg,
               temp_mean_f, temp_max_f, temp_min_f, precip_in
        FROM MARTS.FCT_DAILY_COMPLAINTS_WEATHER
        ORDER BY complaint_date
    """)
    df["complaint_date"] = pd.to_datetime(df["complaint_date"])
    num_cols = [c for c in df.columns if c != "complaint_date"]
    df[num_cols] = df[num_cols].astype(float)
    return df.set_index("complaint_date")


def load_zip_month():
    df = run_query("""
        SELECT zip_code, month_start, borough, complaints, population,
               complaints_per_10k, initial_inspections,
               rat_activity_inspections, failure_rate
        FROM MARTS.FCT_ZIP_MONTH
    """)
    df["month_start"] = pd.to_datetime(df["month_start"])
    for c in ["complaints", "population", "complaints_per_10k",
              "initial_inspections", "rat_activity_inspections", "failure_rate"]:
        df[c] = df[c].astype(float)
    return df


# ---------------------------------------------------------------------------
# Analysis helpers
# ---------------------------------------------------------------------------

def remove_seasonality(series):
    """Subtract the average for that calendar month (across all years)."""
    return series - series.groupby(series.index.month).transform("mean")


def lag_correlations(complaints, temperature, max_lag):
    """Pearson r between complaints today and temperature `lag` days earlier."""
    return pd.DataFrame(
        [{"lag_days": lag, "r": complaints.corr(temperature.shift(lag))}
         for lag in range(max_lag + 1)]
    )


def latest_full_month_comparison(daily):
    monthly = daily["complaint_count"].resample("MS").sum()
    last_day = daily.index.max()
    # A month is "full" only if the data reaches its last day.
    if last_day != last_day + pd.offsets.MonthEnd(0):
        monthly = monthly.iloc[:-1]
    latest_month = monthly.index[-1]
    prior = monthly.get(latest_month - pd.DateOffset(years=1), np.nan)
    return latest_month, monthly.iloc[-1], prior


def title(borough):
    return borough.title() if isinstance(borough, str) else borough


def zip_summary(zip_month, n_months, min_insp=0, min_pop=1, boroughs=None):
    by_zip = (
        zip_month.groupby(["zip_code", "borough"], as_index=False)
        .agg(complaints=("complaints", "sum"),
             population=("population", "max"),
             initial_inspections=("initial_inspections", "sum"),
             rat_activity_inspections=("rat_activity_inspections", "sum"))
    )
    keep = ((by_zip["population"] >= max(min_pop, 1))
            & (by_zip["initial_inspections"] >= min_insp))
    if boroughs is not None:
        keep &= by_zip["borough"].isin(boroughs)
    by_zip = by_zip[keep].copy()
    by_zip["complaints_per_10k_month"] = (
        by_zip["complaints"] / by_zip["population"] * 10_000 / max(n_months, 1)
    )
    by_zip["failure_rate"] = by_zip["rat_activity_inspections"] / by_zip["initial_inspections"]
    by_zip["borough_name"] = by_zip["borough"].map(title)
    return by_zip


def style(fig, height):
    fig.update_layout(
        height=height,
        margin=dict(t=30, b=10, l=10, r=10),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        legend=dict(orientation="h", yanchor="bottom", y=1.02, x=0, title=None),
        hoverlabel=dict(bgcolor="white"),
    )
    fig.update_xaxes(showgrid=False)
    fig.update_yaxes(gridcolor="#E6DFD3")
    return fig


def finding_card(col, number, head, body):
    col.markdown(
        f'<div class="finding"><div class="num">{number}</div>'
        f'<div class="head">{head}</div><div class="body">{body}</div></div>',
        unsafe_allow_html=True,
    )


# ---------------------------------------------------------------------------
# Load data
# ---------------------------------------------------------------------------

try:
    daily_all = load_daily()
    zip_month_all = load_zip_month()
except Exception as exc:  # show a readable error instead of a stack trace
    st.error(f"Could not load data from Snowflake: {exc}")
    st.stop()

max_date = daily_all.index.max()
n_months_all = zip_month_all["month_start"].nunique()

# Headline numbers, always computed on the full history
temp7_all = daily_all["temp_mean_f"].rolling(7, min_periods=7).mean()
raw_corr = lag_correlations(daily_all["complaints_7day_avg"], temp7_all, MAX_LAG)
raw_best = raw_corr.loc[raw_corr["r"].idxmax()]
anom_corr = lag_correlations(remove_seasonality(daily_all["complaints_7day_avg"]),
                             remove_seasonality(temp7_all), MAX_LAG)
anom_best = anom_corr.loc[anom_corr["r"].idxmax()]
zips_all = zip_summary(zip_month_all, n_months_all, min_insp=20, min_pop=5_000)
zip_r_all = zips_all["complaints_per_10k_month"].corr(zips_all["failure_rate"])

latest_month, latest_count, prior_count = latest_full_month_comparison(daily_all)
total_initial = zip_month_all["initial_inspections"].sum()
overall_failure = zip_month_all["rat_activity_inspections"].sum() / total_initial

# ---------------------------------------------------------------------------
# Header
# ---------------------------------------------------------------------------

h_left, h_right = st.columns([3, 1])
with h_left:
    st.markdown(
        '<div class="hero"><div class="eyebrow">NYC Rats · 311 × Health Dept × Weather</div>'
        "<h1>Do rat complaints track the weather — and the rats?</h1>"
        "<p>Every rodent complaint New Yorkers made to 311 since 2020, compared with daily "
        "Central Park weather and the Health Department's own inspection results.</p></div>",
        unsafe_allow_html=True,
    )
with h_right:
    st.markdown(
        '<div style="text-align:right">'
        f'<span class="pill">Data through <b>{max_date:%b %d, %Y}</b></span><br>'
        '<span class="pill">Refreshed daily by Airflow</span></div>',
        unsafe_allow_html=True,
    )

st.write("")

# KPI row
if prior_count and not np.isnan(prior_count):
    delta = f"{(latest_count - prior_count) / prior_count:+.0%} vs {latest_month.year - 1}"
else:
    delta = None

k1, k2, k3, k4 = st.columns(4)
k1.metric("Rodent complaints since 2020", f"{daily_all['complaint_count'].sum():,.0f}")
k2.metric(f"Complaints in {latest_month:%b %Y}", f"{latest_count:,.0f}",
          delta=delta, delta_color="inverse")
k3.metric("Initial inspections finding rats", f"{overall_failure:.1%}")
k4.metric("NYC ZIP codes covered", f"{zip_month_all['zip_code'].nunique():,}")

st.write("")

# Key findings
f1, f2, f3 = st.columns(3)
finding_card(
    f1, f"r = {raw_best['r']:.2f}", "Complaints rise and fall with temperature",
    f"The 7-day complaint average tracks temperature, strongest at a lag of "
    f"{int(raw_best['lag_days'])} days: complaints move with the weather, not after it.",
)
finding_card(
    f2, f"r = {anom_best['r']:.2f}", "…but most of that is just the seasons",
    "Compared with what's normal for that month, an unusually warm week moves complaints "
    "far less than summer vs. winter does.",
)
finding_card(
    f3, f"r = {zip_r_all:.2f}", "Complaints only partly reflect real rats",
    f"Across {len(zips_all)} ZIPs, complaint rates and inspection failure rates are only "
    "weakly related, so some neighborhoods report far more (or less) than inspectors find.",
)

st.write("")
st.write("")

# Explore section: date range + four views
st.divider()
st.markdown(
    '<p class="explore-title">Explore the data</p>'
    '<p class="explore-sub">Four views. Pick one below; the date range applies to all of them.</p>',
    unsafe_allow_html=True,
)
min_d, max_d = daily_all.index.min().date(), max_date.date()
date_range = st.slider("Date range", min_value=min_d, max_value=max_d,
                       value=(min_d, max_d), format="MMM YYYY")
start, end = pd.Timestamp(date_range[0]), pd.Timestamp(date_range[1])
daily = daily_all.loc[start:end]
zip_month = zip_month_all[
    (zip_month_all["month_start"] >= start.to_period("M").to_timestamp())
    & (zip_month_all["month_start"] <= end)
]
n_months = max(zip_month["month_start"].nunique(), 1)

tab_weather, tab_zip, tab_borough, tab_about = st.tabs([
    "🌡️  1 · Weather\nComplaints vs. temperature",
    "📍  2 · Neighborhoods\nComplaints vs. inspections by ZIP",
    "🏙️  3 · Boroughs\nTrends since 2020",
    "🛠️  4 · How it's built\nPipeline and caveats",
])

# ---------------------------------------------------------------------------
# Tab 1: complaints vs temperature
# ---------------------------------------------------------------------------

with tab_weather:
    st.subheader("Do complaints follow warm weather?")
    st.markdown('<p class="section-note">Slide the temperature line back in time to see '
                "whether complaints react to the weather with a delay.</p>",
                unsafe_allow_html=True)

    c1, c2 = st.columns([2, 1])
    lag = c1.slider("Shift temperature by (days)", 0, MAX_LAG, 0)
    deseason = c2.toggle(
        "Remove seasonality", value=False,
        help="Subtract each calendar month's average from both series. Answers: is a "
             "warmer-than-usual week followed by more complaints than usual?",
    )

    complaints = daily["complaints_7day_avg"]
    temp = daily["temp_mean_f"].rolling(7, min_periods=7).mean()
    if deseason:
        complaints, temp = remove_seasonality(complaints), remove_seasonality(temp)
    corr = lag_correlations(complaints, temp, MAX_LAG)
    best = corr.loc[corr["r"].idxmax()]

    left, right = st.columns([5, 2])
    with left:
        fig = make_subplots(specs=[[{"secondary_y": True}]])
        fig.add_trace(go.Scatter(x=complaints.index, y=complaints, name="Complaints (7-day avg)",
                                 line=dict(color=INK, width=1.6)), secondary_y=False)
        fig.add_trace(go.Scatter(x=temp.index, y=temp.shift(lag),
                                 name=f"Temperature °F (7-day avg, {lag} days earlier)",
                                 line=dict(color=ACCENT, width=1.6)), secondary_y=True)
        fig.update_yaxes(title_text="Complaints / day" + (" vs. usual" if deseason else ""),
                         secondary_y=False)
        fig.update_yaxes(title_text="°F" + (" vs. usual" if deseason else ""),
                         secondary_y=True, showgrid=False)
        st.plotly_chart(style(fig, 430), use_container_width=True)

    with right:
        colors = [ACCENT if l == best["lag_days"] else INK if l == lag else MUTED
                  for l in corr["lag_days"]]
        bar = go.Figure(go.Bar(x=corr["lag_days"], y=corr["r"], marker_color=colors,
                               hovertemplate="lag %{x} days<br>r = %{y:.3f}<extra></extra>"))
        bar.update_layout(xaxis_title="Temperature lag (days)", yaxis_title="Pearson r",
                          showlegend=False)
        st.plotly_chart(style(bar, 300), use_container_width=True)
        st.markdown(
            f"**Strongest at {int(best['lag_days'])} days** (r = {best['r']:.2f})  \n"
            f"Your selection: {lag} days (r = {corr.loc[lag, 'r']:.2f})"
        )

# ---------------------------------------------------------------------------
# Tab 2: complaints vs inspection results by ZIP
# ---------------------------------------------------------------------------

with tab_zip:
    st.subheader("Do the ZIPs that complain most actually have the most rats?")
    st.markdown('<p class="section-note">Each bubble is a ZIP code. Right = more complaints '
                "per resident; up = inspectors find rats more often.</p>",
                unsafe_allow_html=True)

    present = [b for b in BOROUGHS if b in set(zip_month["borough"].dropna())]
    c1, c2, c3 = st.columns([2, 1, 1])
    boroughs = c1.multiselect("Boroughs", present, default=present, format_func=title)
    min_insp = c2.slider("Min. initial inspections", 0, 500, 20, step=10,
                         help="Hides ZIPs with too few inspections for a stable failure rate.")
    min_pop = c3.number_input("Min. ZIP population", 0, 100_000, 5_000, step=1_000,
                              help="Mostly commercial ZIPs (e.g. the Financial District) have "
                                   "few residents, which inflates complaints per resident.")

    by_zip = zip_summary(zip_month, n_months, min_insp, min_pop, boroughs)
    if by_zip.empty:
        st.info("No ZIPs match these filters.")
    else:
        x_med = by_zip["complaints_per_10k_month"].median()
        y_med = by_zip["failure_rate"].median()
        scatter = px.scatter(
            by_zip, x="complaints_per_10k_month", y="failure_rate",
            color="borough_name", size="initial_inspections", size_max=26,
            color_discrete_map=BOROUGH_COLORS, category_orders=BOROUGH_ORDER,
            hover_name="zip_code",
            hover_data={"borough_name": True, "complaints": ":,.0f",
                        "initial_inspections": ":,.0f", "failure_rate": ":.1%",
                        "complaints_per_10k_month": ":.2f"},
            labels={"complaints_per_10k_month": "Complaints per 10k residents per month",
                    "failure_rate": "Initial inspections finding rats",
                    "borough_name": "Borough", "complaints": "Complaints",
                    "initial_inspections": "Initial inspections"},
        )
        scatter.update_traces(marker=dict(opacity=0.8, line=dict(width=0.5, color="white")))
        scatter.add_vline(x=x_med, line_dash="dot", line_color="#9AA5B1")
        scatter.add_hline(y=y_med, line_dash="dot", line_color="#9AA5B1")
        scatter.add_annotation(xref="x domain", yref="y domain", x=0.99, y=0.02,
                               text="<b>Over-reported?</b><br>many complaints, few rats found",
                               showarrow=False, xanchor="right", yanchor="bottom",
                               align="right", font=dict(color="#7B8794", size=12))
        scatter.add_annotation(xref="x domain", yref="y domain", x=0.01, y=0.98,
                               text="<b>Under-reported?</b><br>few complaints, many rats found",
                               showarrow=False, xanchor="left", yanchor="top",
                               align="left", font=dict(color="#7B8794", size=12))
        scatter.update_layout(yaxis_tickformat=".0%")
        st.plotly_chart(style(scatter, 540), use_container_width=True)

        zip_r = by_zip["complaints_per_10k_month"].corr(by_zip["failure_rate"])
        st.caption(f"{len(by_zip)} ZIPs · r = {zip_r:.2f} between complaint rate and failure "
                   "rate · dotted lines are medians · bubble size = number of initial inspections")

# ---------------------------------------------------------------------------
# Tab 3: trends by borough
# ---------------------------------------------------------------------------

with tab_borough:
    st.subheader("How has each borough changed since 2020?")
    zm = zip_month.copy()
    zm["year"] = zm["month_start"].dt.year
    pop_by_borough = (zm.dropna(subset=["population"]).drop_duplicates("zip_code")
                      .groupby("borough")["population"].sum())
    yearly = (zm.groupby(["year", "borough"], as_index=False)
              .agg(complaints=("complaints", "sum"),
                   initial_inspections=("initial_inspections", "sum"),
                   rat_activity_inspections=("rat_activity_inspections", "sum")))
    yearly = yearly[yearly["borough"].isin(BOROUGHS)]
    yearly["complaints_per_10k"] = (yearly["complaints"]
                                    / yearly["borough"].map(pop_by_borough) * 10_000)
    yearly["failure_rate"] = (yearly["rat_activity_inspections"]
                              / yearly["initial_inspections"].replace(0, np.nan))
    yearly["borough_name"] = yearly["borough"].map(title)

    t1, t2 = st.columns(2)
    with t1:
        st.markdown("**Complaints per 10k residents**")
        fig_c = px.bar(yearly, x="year", y="complaints_per_10k", color="borough_name",
                       barmode="group", color_discrete_map=BOROUGH_COLORS,
                       category_orders=BOROUGH_ORDER,
                       labels={"complaints_per_10k": "", "year": "", "borough_name": "Borough"})
        st.plotly_chart(style(fig_c, 380), use_container_width=True)
    with t2:
        st.markdown("**Initial inspections finding rats**")
        fig_f = px.line(yearly, x="year", y="failure_rate", color="borough_name", markers=True,
                        color_discrete_map=BOROUGH_COLORS, category_orders=BOROUGH_ORDER,
                        labels={"failure_rate": "", "year": "", "borough_name": "Borough"})
        fig_f.update_layout(yaxis_tickformat=".0%")
        st.plotly_chart(style(fig_f, 380), use_container_width=True)
    st.caption(f"{max_date.year} is a partial year (data through {max_date:%b %d, %Y}).")

# ---------------------------------------------------------------------------
# Tab 4: how it's built + caveats
# ---------------------------------------------------------------------------

with tab_about:
    a1, a2 = st.columns([3, 2])
    with a1:
        st.subheader("Pipeline")
        st.markdown(
            "1. **Extract & load (Python):** incremental pulls from the NYC Open Data "
            "(Socrata) API and the Open-Meteo archive, MERGEd into Snowflake `RAW` tables.\n"
            "2. **Transform (dbt):** `staging` views clean and type the data, "
            "`intermediate` aggregates, and `marts` tables feed this app. "
            "Tests cover keys, accepted values, relationships and source freshness.\n"
            "3. **Orchestrate (Airflow):** a daily DAG runs the extracts, "
            "`dbt source freshness`, `dbt build` and a final check on the marts.\n"
            "4. **Serve (Streamlit):** this app queries only the `MARTS` schema."
        )
        lineage = REPO_ROOT / "docs" / "lineage.png"
        if lineage.exists():
            st.image(str(lineage), caption="dbt lineage graph")
    with a2:
        st.subheader("Caveats")
        st.markdown(
            "- **Correlation is not causation.** Temperature moves with season, daylight "
            "and time spent outdoors.\n"
            "- **311 measures reporting behavior**, not rat populations.\n"
            "- **Initial inspections** include proactive (indexing) inspections, so heavily "
            "indexed neighborhoods get more of them.\n"
            "- Rodent inspections were **paused March 18 – May 12, 2020** (COVID-19).\n"
            "- Population is ACS 5-year by **ZCTA**, which approximates USPS ZIP codes.\n"
            "- Weather is one station (Central Park) for the whole city."
        )
