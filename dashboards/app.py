"""Dashboard de restitution du prototype Big Data sur données synthétiques."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

DATA = Path(__file__).resolve().parents[1] / "data" / "dashboard"


@st.cache_data(show_spinner=False)
def load_table(name: str) -> pd.DataFrame:
    files = sorted((DATA / name).glob("part-*.csv"))
    if not files:
        return pd.DataFrame()
    return pd.concat((pd.read_csv(path) for path in files), ignore_index=True)


def choices(frame: pd.DataFrame, column: str) -> list[str]:
    if column not in frame:
        return []
    return sorted(frame[column].dropna().astype(str).unique().tolist())


st.set_page_config(page_title="Ciments Big Data", page_icon="🏭", layout="wide")
st.title("Plateforme Big Data industrielle — données synthétiques")
st.caption("Prototype local conteneurisé. Aucune donnée interne ou réelle de Ciments du Maroc n’est utilisée.")

equipment = load_table("gold_equipment_daily_kpi")
site_daily = load_table("gold_site_daily_kpi")
quality = load_table("gold_data_quality_daily")
alarms = load_table("gold_alarms_daily")
pipelines = load_table("gold_pipeline_performance")
streaming = load_table("gold_streaming_metrics")

if equipment.empty:
    st.error("Exports Gold absents. Exécutez export_gold_for_dashboard.py avant le dashboard.")
    st.stop()

for frame in (equipment, site_daily, quality, alarms):
    if "event_date" in frame:
        frame["event_date"] = pd.to_datetime(frame["event_date"], errors="coerce")

st.sidebar.header("Filtres")
dates = equipment["event_date"].dropna()
date_range = st.sidebar.date_input(
    "Date", value=(dates.min().date(), dates.max().date()), min_value=dates.min().date(), max_value=dates.max().date()
)
selected_sites = st.sidebar.multiselect("Site", choices(equipment, "site_id"))
selected_workshops = st.sidebar.multiselect("Atelier", choices(equipment, "workshop_id"))
selected_equipment = st.sidebar.multiselect("Équipement", choices(equipment, "equipment_id"))
selected_types = st.sidebar.multiselect("Type", choices(equipment, "equipment_type"))
selected_state = st.sidebar.selectbox("État d’exploitation", ["ALL", "RUNNING", "STOPPED", "IDLE", "MAINTENANCE"])

filtered = equipment.copy()
if isinstance(date_range, tuple) and len(date_range) == 2:
    filtered = filtered[filtered["event_date"].dt.date.between(date_range[0], date_range[1])]
for column, values in (
    ("site_id", selected_sites), ("workshop_id", selected_workshops),
    ("equipment_id", selected_equipment), ("equipment_type", selected_types),
):
    if values:
        filtered = filtered[filtered[column].astype(str).isin(values)]

state_column = {
    "RUNNING": "running_hours", "STOPPED": "stopped_hours", "IDLE": "idle_hours",
    "MAINTENANCE": "maintenance_hours",
}.get(selected_state)

production = filtered["total_production_tonnes"].sum()
energy = filtered["total_electrical_energy_kwh"].sum()
specific = energy / production if production > 0 else None
availability = filtered["running_hours"].sum() / max(
    filtered[["running_hours", "stopped_hours", "idle_hours"]].sum().sum(), 1e-9
)
valid_rows = int(quality["valid_rows"].sum()) if not quality.empty else 0
rejected_rows = int(quality["rejected_rows"].sum()) if not quality.empty else 0

cols = st.columns(6)
cols[0].metric("Mesures Gold", f"{int(filtered['measurement_count'].sum()):,}")
cols[1].metric("Production (t)", f"{production:,.1f}")
cols[2].metric("Énergie (kWh)", f"{energy:,.1f}")
cols[3].metric("Conso. spécifique", "N/A" if specific is None else f"{specific:.2f} kWh/t")
cols[4].metric("Disponibilité", f"{availability:.1%}")
cols[5].metric("Validité", f"{valid_rows / max(valid_rows + rejected_rows, 1):.2%}")

tab_overview, tab_quality, tab_stream, tab_ops = st.tabs(
    ["Production & énergie", "Qualité & alarmes", "Streaming", "Pipelines & benchmarks"]
)
with tab_overview:
    daily = filtered.groupby("event_date", as_index=False).agg(
        production_tonnes=("total_production_tonnes", "sum"),
        energy_kwh=("total_electrical_energy_kwh", "sum"),
    )
    st.plotly_chart(px.line(daily, x="event_date", y=["production_tonnes", "energy_kwh"], markers=True), use_container_width=True)
    if state_column:
        state = filtered.groupby("equipment_id", as_index=False)[state_column].sum().nlargest(15, state_column)
        st.plotly_chart(px.bar(state, x="equipment_id", y=state_column, title=f"Heures {selected_state}"), use_container_width=True)
    top = filtered.groupby("equipment_id", as_index=False)["total_production_tonnes"].sum().nlargest(15, "total_production_tonnes")
    st.plotly_chart(px.bar(top, x="equipment_id", y="total_production_tonnes", title="Top production"), use_container_width=True)

with tab_quality:
    st.dataframe(quality.sort_values("event_date") if not quality.empty else quality, use_container_width=True)
    if not alarms.empty:
        alarm_chart = alarms.groupby("workshop_id", as_index=False)["alarm_count"].sum()
        st.plotly_chart(px.bar(alarm_chart, x="workshop_id", y="alarm_count", title="Alarmes par atelier"), use_container_width=True)

with tab_stream:
    if streaming.empty:
        st.info("Aucune métrique streaming exportée.")
    else:
        st.metric("Fenêtres closes", f"{len(streaming):,}")
        st.dataframe(streaming.tail(100), use_container_width=True)

with tab_ops:
    if not pipelines.empty:
        st.plotly_chart(px.bar(pipelines, x="pipeline", y="duration_seconds", color="status", title="Durée des pipelines"), use_container_width=True)
        st.dataframe(pipelines.sort_values("start_time", ascending=False), use_container_width=True)
    benchmark = Path(__file__).resolve().parents[1] / "benchmarks" / "results" / "benchmark_results.csv"
    if benchmark.exists():
        benchmark_df = pd.read_csv(benchmark)
        st.dataframe(benchmark_df, use_container_width=True)
        successes = benchmark_df[benchmark_df["status"] == "SUCCESS"]
        st.plotly_chart(px.bar(successes, x="stage", y="duration_seconds", color="worker_count", facet_col="input_format", barmode="group"), use_container_width=True)
