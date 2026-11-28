"""Streamlit dashboard. Talks only to the FastAPI backend, never to the database.

Run from the repo root:  streamlit run dashboard/app.py
"""
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import pandas as pd
import plotly.express as px
import requests
import streamlit as st

from config.settings import VALID_LOCATIONS, VALID_WEATHER

API_URL = os.getenv("API_URL", "http://localhost:8000")
COLORS = {"Low": "#2ecc71", "Medium": "#f39c12", "High": "#e74c3c"}
ICONS = {"Low": "🟢", "Medium": "🟠", "High": "🔴"}
LEVEL_ORDER = ["Low", "Medium", "High"]

st.set_page_config(page_title="StreamAI Traffic Dashboard", page_icon="🚦", layout="wide")


def api_get(path: str, params: dict = None):
    """GET from the backend. Returns None on any failure so the page never crashes."""
    try:
        response = requests.get(f"{API_URL}{path}", params=params, timeout=10)
        response.raise_for_status()
        return response.json()
    except requests.RequestException:
        return None


def render_status_cards(df: pd.DataFrame) -> None:
    """One card per location, showing its newest reading and predicted congestion."""
    latest = df.sort_values("event_time").groupby("location").tail(1).sort_values("location")
    columns = st.columns(len(latest))
    for column, (_, row) in zip(columns, latest.iterrows()):
        label = row["congestion_label"]
        column.metric(
            label=f"{ICONS[label]} {row['location'].replace('_', ' ')}",
            value=label,
            delta=f"{row['average_speed']:.0f} km/h · {row['vehicle_count']} vehicles",
            delta_color="off",
        )


def render_trends(df: pd.DataFrame) -> None:
    ordered = df.sort_values("event_time")
    left, right = st.columns(2)
    fig_count = px.line(ordered, x="event_time", y="vehicle_count", color="location",
                        title="Vehicle count over time")
    fig_speed = px.line(ordered, x="event_time", y="average_speed", color="location",
                        title="Average speed (km/h) over time")
    for fig in (fig_count, fig_speed):
        fig.update_layout(xaxis_title=None, legend_title=None, margin=dict(t=50, b=10))
    left.plotly_chart(fig_count, width="stretch")
    right.plotly_chart(fig_speed, width="stretch")


def render_location_stats(df: pd.DataFrame) -> None:
    st.subheader("Location statistics")
    left, right = st.columns(2)

    fig = px.histogram(df, x="location", color="congestion_label", barmode="group",
                       color_discrete_map=COLORS, category_orders={"congestion_label": LEVEL_ORDER},
                       title="Predicted congestion by location")
    fig.update_layout(xaxis_title=None, yaxis_title="readings", legend_title=None)
    left.plotly_chart(fig, width="stretch")

    stats = api_get("/stats/locations", {"minutes": 60})
    if stats:
        table = pd.DataFrame(stats).rename(columns={
            "location": "Location", "readings": "Readings (60 min)",
            "avg_vehicle_count": "Avg vehicles", "avg_speed": "Avg speed (km/h)",
            "avg_congestion": "Avg level (0-2)", "high_congestion_pct": "% High"})
        right.markdown("**Last 60 minutes**")
        right.dataframe(table, hide_index=True, width="stretch")


def render_whatif() -> None:
    """Manual prediction form. The result is kept in session_state so the
    auto-refresh does not wipe it.

    The form key ("whatif_form") and the session key ("whatif_result") must differ:
    Streamlit forbids writing to a session_state key that a widget already owns.
    """
    with st.sidebar.expander("What-if prediction", expanded=False):
        with st.form("whatif_form"):
            location = st.selectbox("Location", VALID_LOCATIONS)
            weather = st.selectbox("Weather", VALID_WEATHER)
            vehicles = st.number_input("Vehicle count", 0, 1000, 150)
            speed = st.number_input("Average speed (km/h)", 0.0, 150.0, 30.0)
            temperature = st.number_input("Temperature (°C)", -50.0, 60.0, 25.0)
            submitted = st.form_submit_button("Predict")
        if submitted:
            try:
                response = requests.post(f"{API_URL}/predict", timeout=10, json={
                    "vehicle_count": int(vehicles), "average_speed": speed,
                    "weather": weather, "temperature": temperature, "location": location})
                st.session_state["whatif_result"] = response.json()
            except requests.RequestException:
                st.session_state["whatif_result"] = {"detail": "API unreachable"}
        result = st.session_state.get("whatif_result")
        if result:
            if "congestion_label" in result:
                st.success(f"{ICONS[result['congestion_label']]} {result['congestion_label']} "
                           f"({result['confidence']:.0%} confidence)")
            else:
                st.error(str(result.get("detail", "Prediction failed")))


def render_dashboard(limit: int) -> None:
    health = api_get("/health")
    if health is None:
        st.error(f"Cannot reach the API at {API_URL}. Is the backend running?")
        return
    if not health["database_connected"]:
        st.warning("API is up but the database is not connected.")
        return

    data = api_get("/traffic/latest", {"limit": limit})
    if not data:
        st.info("No data yet. Start the Kafka producer and the Spark job.")
        return

    df = pd.DataFrame(data)
    df["event_time"] = pd.to_datetime(df["event_time"])

    st.caption(f"Latest reading: {df['event_time'].max():%Y-%m-%d %H:%M:%S} · "
               f"{len(df)} readings loaded")

    st.subheader("Current traffic status")
    render_status_cards(df)

    summary = st.columns(3)
    summary[0].metric("Average speed", f"{df['average_speed'].mean():.1f} km/h")
    summary[1].metric("Average vehicle count", f"{df['vehicle_count'].mean():.0f}")
    summary[2].metric("Readings predicted High", f"{(df['congestion_level'] == 2).mean():.0%}")

    st.subheader("Trends")
    render_trends(df)
    render_location_stats(df)

    with st.expander("Latest readings (raw)"):
        st.dataframe(df.sort_values("event_time", ascending=False).head(30),
                     hide_index=True, width="stretch")


# ---------------- page ----------------
st.title("🚦 StreamAI: Real-Time Traffic Analytics")
st.sidebar.header("Controls")
auto_refresh = st.sidebar.checkbox("Auto-refresh", value=True)
refresh_seconds = st.sidebar.slider("Refresh every (seconds)", 2, 30, 5)
reading_limit = st.sidebar.slider("Readings to load", 50, 500, 200, step=50)
render_whatif()

render_dashboard(reading_limit)

if auto_refresh:
    time.sleep(refresh_seconds)
    st.rerun()