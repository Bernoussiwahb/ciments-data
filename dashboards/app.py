"""Dashboard de restitution du prototype Big Data sur données synthétiques."""

from __future__ import annotations

import json
import os
from pathlib import Path
from urllib.error import URLError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen

import pandas as pd
import plotly.express as px
import streamlit as st

DATA = Path(__file__).resolve().parents[1] / "data" / "dashboard"
NOTIFICATION_API_URL = os.getenv(
    "NOTIFICATION_API_URL",
    "http://notification-service:8085",
).rstrip("/")


@st.cache_data(show_spinner=False)
def load_table(name: str) -> pd.DataFrame:
    files = sorted((DATA / name).glob("part-*.csv"))
    if not files:
        return pd.DataFrame()
    # Spark CSV utilise par défaut l'antislash pour échapper les guillemets
    # présents dans les colonnes JSON (par exemple parameters_json). Sans cet
    # escapechar, Pandas interprète les virgules du JSON comme des séparateurs.
    frames = [pd.read_csv(path, encoding="utf-8", escapechar="\\") for path in files]
    expected_columns = frames[0].columns.tolist()
    for path, frame in zip(files[1:], frames[1:], strict=True):
        if frame.columns.tolist() != expected_columns:
            raise ValueError(
                f"Schéma CSV incompatible pour {name}: {path.name} ne contient pas "
                f"les colonnes attendues {expected_columns}."
            )
    return pd.concat(frames, ignore_index=True)


def choices(frame: pd.DataFrame, column: str) -> list[str]:
    if column not in frame:
        return []
    return sorted(frame[column].dropna().astype(str).unique().tolist())


def notification_api(path: str, *, method: str = "GET"):
    request = Request(
        f"{NOTIFICATION_API_URL}{path}",
        data=b"" if method != "GET" else None,
        method=method,
        headers={"Accept": "application/json"},
    )
    with urlopen(request, timeout=3) as response:  # noqa: S310 - URL interne fixe
        return json.loads(response.read().decode("utf-8"))


@st.cache_data(ttl=5, show_spinner=False)
def load_notifications(limit: int = 500) -> tuple[pd.DataFrame, str | None]:
    try:
        payload = notification_api(f"/notifications?{urlencode({'limit': limit})}")
        return pd.DataFrame(payload), None
    except (OSError, URLError, TimeoutError, ValueError, json.JSONDecodeError) as exc:
        return pd.DataFrame(), str(exc)


def update_notification(alert_id: str, action: str) -> None:
    notification_api(
        f"/notifications/{quote(alert_id, safe='')}/{action}",
        method="POST",
    )


st.set_page_config(page_title="Ciments Big Data", page_icon="🏭", layout="wide")
st.title("Plateforme Big Data industrielle — données synthétiques")
st.caption("Prototype local conteneurisé. Aucune donnée interne ou réelle de Ciments du Maroc n’est utilisée.")

equipment = load_table("gold_equipment_daily_kpi")
site_daily = load_table("gold_site_daily_kpi")
quality = load_table("gold_data_quality_daily")
alarms = load_table("gold_alarms_daily")
pipelines = load_table("gold_pipeline_performance")
streaming = load_table("gold_streaming_metrics")
notifications, notification_error = load_notifications()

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
if not notifications.empty:
    for column in ("event_timestamp", "last_seen_at", "last_received_at"):
        notifications[column] = pd.to_datetime(
            notifications[column],
            errors="coerce",
            utc=True,
        )
    open_critical = notifications[
        (notifications["status"] == "OPEN")
        & (notifications["severity"] == "CRITICAL")
    ]
    if not open_critical.empty:
        st.error(
            f"🚨 {len(open_critical)} alerte(s) critique(s) ouverte(s). "
            "Consultez le Centre de notifications."
        )

cols = st.columns(6)
cols[0].metric("Mesures Gold", f"{int(filtered['measurement_count'].sum()):,}")
cols[1].metric("Production (t)", f"{production:,.1f}")
cols[2].metric("Énergie (kWh)", f"{energy:,.1f}")
cols[3].metric("Conso. spécifique", "N/A" if specific is None else f"{specific:.2f} kWh/t")
cols[4].metric("Disponibilité", f"{availability:.1%}")
cols[5].metric("Validité", f"{valid_rows / max(valid_rows + rejected_rows, 1):.2%}")

tab_overview, tab_quality, tab_stream, tab_notifications, tab_ops = st.tabs(
    [
        "Production & énergie",
        "Qualité & alarmes",
        "Streaming",
        "Centre de notifications",
        "Pipelines & benchmarks",
    ]
)
with tab_overview:
    daily = filtered.groupby("event_date", as_index=False).agg(
        production_tonnes=("total_production_tonnes", "sum"),
        energy_kwh=("total_electrical_energy_kwh", "sum"),
    )
    st.plotly_chart(
        px.line(daily, x="event_date", y=["production_tonnes", "energy_kwh"], markers=True),
        width="stretch",
    )
    if state_column:
        state = filtered.groupby("equipment_id", as_index=False)[state_column].sum().nlargest(15, state_column)
        st.plotly_chart(
            px.bar(state, x="equipment_id", y=state_column, title=f"Heures {selected_state}"),
            width="stretch",
        )
    top = filtered.groupby("equipment_id", as_index=False)["total_production_tonnes"].sum().nlargest(15, "total_production_tonnes")
    st.plotly_chart(
        px.bar(top, x="equipment_id", y="total_production_tonnes", title="Top production"),
        width="stretch",
    )

with tab_quality:
    st.dataframe(quality.sort_values("event_date") if not quality.empty else quality, width="stretch")
    if not alarms.empty:
        alarm_chart = alarms.groupby("workshop_id", as_index=False)["alarm_count"].sum()
        st.plotly_chart(
            px.bar(alarm_chart, x="workshop_id", y="alarm_count", title="Alarmes par atelier"),
            width="stretch",
        )

with tab_stream:
    if streaming.empty:
        st.info("Aucune métrique streaming exportée.")
    else:
        st.metric("Fenêtres closes", f"{len(streaming):,}")
        st.dataframe(streaming.tail(100), width="stretch")

with tab_notifications:
    st.subheader("Centre de notifications industrielles")
    st.caption(
        "Alertes issues du flux Kafka, regroupées pendant le délai anti-spam. "
        "Les e-mails de démonstration sont capturés localement par Mailpit."
    )
    st.link_button("📧 Ouvrir la boîte e-mail Mailpit", "http://localhost:8025")
    if notification_error:
        st.info(
            "Le service de notification n'est pas joignable. "
            "Démarrez le profil dashboard pour activer cette fonction."
        )
    elif notifications.empty:
        st.success("Aucune notification enregistrée pour le moment.")
    else:
        open_alerts = notifications[notifications["status"] == "OPEN"]
        notification_cols = st.columns(4)
        notification_cols[0].metric("Incidents", f"{len(notifications):,}")
        notification_cols[1].metric("Ouverts", f"{len(open_alerts):,}")
        notification_cols[2].metric(
            "Critiques ouverts",
            f"{len(open_alerts[open_alerts['severity'] == 'CRITICAL']):,}",
        )
        notification_cols[3].metric(
            "E-mails envoyés",
            f"{int((notifications['email_status'] == 'SENT').sum()):,}",
        )

        status_filter = st.selectbox(
            "Statut des notifications",
            ["TOUS", "OPEN", "ACKNOWLEDGED", "RESOLVED"],
        )
        severity_filter = st.multiselect(
            "Sévérité",
            ["CRITICAL", "WARNING", "INFO"],
            default=["CRITICAL", "WARNING", "INFO"],
        )
        displayed_notifications = notifications.copy()
        if status_filter != "TOUS":
            displayed_notifications = displayed_notifications[
                displayed_notifications["status"] == status_filter
            ]
        if severity_filter:
            displayed_notifications = displayed_notifications[
                displayed_notifications["severity"].isin(severity_filter)
            ]

        visible_columns = [
            "severity",
            "status",
            "last_seen_at",
            "site_id",
            "workshop_id",
            "equipment_id",
            "rule_id",
            "metric",
            "observed_value",
            "threshold_value",
            "occurrence_count",
            "email_status",
            "message",
        ]
        st.dataframe(
            displayed_notifications[visible_columns],
            width="stretch",
            hide_index=True,
        )

        actionable = notifications[
            notifications["status"].isin(["OPEN", "ACKNOWLEDGED"])
        ]
        if not actionable.empty:
            labels = {
                (
                    f"{row.severity} | {row.equipment_id} | {row.rule_id} | "
                    f"{row.status}"
                ): row.alert_id
                for row in actionable.itertuples()
            }
            selected_label = st.selectbox(
                "Incident à traiter",
                list(labels),
            )
            selected_alert_id = labels[selected_label]
            action_cols = st.columns(2)
            if action_cols[0].button("Accuser réception", width="stretch"):
                try:
                    update_notification(selected_alert_id, "acknowledge")
                    load_notifications.clear()
                    st.rerun()
                except (OSError, URLError, TimeoutError, ValueError) as exc:
                    st.error(f"Échec de l'acquittement : {exc}")
            if action_cols[1].button("Marquer comme résolu", width="stretch"):
                try:
                    update_notification(selected_alert_id, "resolve")
                    load_notifications.clear()
                    st.rerun()
                except (OSError, URLError, TimeoutError, ValueError) as exc:
                    st.error(f"Échec de la résolution : {exc}")

with tab_ops:
    if not pipelines.empty:
        st.plotly_chart(
            px.bar(
                pipelines,
                x="pipeline",
                y="duration_seconds",
                color="status",
                title="Durée des pipelines",
            ),
            width="stretch",
        )
        st.dataframe(pipelines.sort_values("start_time", ascending=False), width="stretch")
    benchmark = Path(__file__).resolve().parents[1] / "benchmarks" / "results" / "benchmark_results.csv"
    if benchmark.exists():
        benchmark_df = pd.read_csv(benchmark)
        st.dataframe(benchmark_df, width="stretch")
        successes = benchmark_df[benchmark_df["status"] == "SUCCESS"]
        st.plotly_chart(
            px.bar(
                successes,
                x="stage",
                y="duration_seconds",
                color="worker_count",
                facet_col="input_format",
                barmode="group",
            ),
            width="stretch",
        )
