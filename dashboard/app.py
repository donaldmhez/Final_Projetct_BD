
"""Tableau de bord du pipeline meteorologique."""

from datetime import datetime, timedelta, timezone

import pandas as pd
import plotly.express as px
import streamlit as st

from common.postgres import get_connection

from common.redis_store import (
    get_redis_connection,
    get_latest_weather,
    get_temperature_ranking,
)

from common.stations import STATIONS


st.set_page_config(
    page_title="Weather Data Pipeline",
    page_icon="🌦️",
    layout="wide",
)


STATION_NAMES = {
    station["station_id"]: station["city"]
    for station in STATIONS
}


INDICATORS = {
    "Temperature (°C)": "temperature",
    "Humidite (%)": "humidity",
    "Vitesse du vent (km/h)": "wind_speed",
    "Precipitations (mm)": "precipitation",
    "Pression atmospherique (hPa)": "surface_pressure",
}


def load_history(start_date, end_date, stations, interval):

    query = """
        SELECT
            station_id,
            observed_at,
            temperature,
            humidity,
            wind_speed,
            precipitation,
            surface_pressure
        FROM weather_measurements
        WHERE observed_at >= %s
          AND observed_at < %s
          AND station_id = ANY(%s)
          AND interval_seconds = %s
        ORDER BY observed_at, station_id
    """

    connection = get_connection()

    try:

        rows = connection.execute(
            query,
            (
                start_date,
                end_date,
                stations,
                interval,
            ),
        ).fetchall()

        return pd.DataFrame(rows)

    finally:

        connection.close()


def show_history():

    st.header("Historique meteorologique")

    st.caption("Source des donnees : PostgreSQL")

    today = datetime.now(timezone.utc).date()

    col1, col2 = st.columns(2)

    with col1:

        start_date = st.date_input(
            "Date de debut",
            value=today - timedelta(days=30),
        )

    with col2:

        end_date = st.date_input(
            "Date de fin",
            value=today,
        )

    stations = st.multiselect(
        "Stations meteorologiques",
        options=list(STATION_NAMES),
        default=list(STATION_NAMES),
        format_func=lambda value: STATION_NAMES[value],
    )

    resolution = st.selectbox(
        "Resolution des mesures",
        ["Historique - 1 heure", "Streaming - 15 minutes"],
    )

    interval = (
        3600 if resolution == "Historique - 1 heure"
        else 900
    )

    indicator = st.selectbox(
        "Indicateur meteorologique",
        list(INDICATORS),
    )

    if start_date > end_date:

        st.error("La periode selectionnee est invalide.")
        return

    if not stations:

        st.warning("Selectionnez au moins une station.")
        return

    start_utc = datetime.combine(
        start_date,
        datetime.min.time(),
        tzinfo=timezone.utc,
    )

    end_utc = datetime.combine(
        end_date + timedelta(days=1),
        datetime.min.time(),
        tzinfo=timezone.utc,
    )

    try:

        df = load_history(
            start_utc,
            end_utc,
            stations,
            interval,
        )

    except Exception:

        st.error("Impossible de lire PostgreSQL.")
        return

    if df.empty:

        st.warning("Aucune mesure pour cette periode.")
        return

    df["Ville"] = df["station_id"].map(STATION_NAMES)

    field = INDICATORS[indicator]

    col1, col2, col3 = st.columns(3)

    col1.metric("Nombre de mesures", len(df))

    col2.metric(
        "Stations",
        df["station_id"].nunique(),
    )

    col3.metric(
        "Valeur moyenne",
        f"{df[field].mean():.2f}",
    )

    figure = px.line(
        df,
        x="observed_at",
        y=field,
        color="Ville",
        title=f"Evolution : {indicator}",
        labels={
            "observed_at": "Date et heure UTC",
            field: indicator,
        },
    )

    st.plotly_chart(
        figure,
        use_container_width=True,
    )

    st.subheader("Donnees meteorologiques")

    st.dataframe(
        df,
        use_container_width=True,
        hide_index=True,
    )


@st.fragment(run_every="5s")
def show_live():

    st.header("Meteorologie en temps reel")

    st.caption(
        "Source : Redis | Actualisation toutes les 5 secondes"
    )

    client = None

    try:

        client = get_redis_connection()

        columns = st.columns(len(STATIONS))

        for column, station in zip(columns, STATIONS):

            station_id = station["station_id"]

            data = get_latest_weather(
                client,
                station_id,
            )

            with column:

                st.subheader(station["city"])

                st.caption(station["country"])

                if not data:

                    st.info("En attente de donnees")
                    continue

                st.metric(
                    "Temperature",
                    f"{float(data['temperature']):.1f} °C",
                )

                st.metric(
                    "Humidite",
                    f"{float(data['humidity']):.1f} %",
                )

                st.metric(
                    "Vent",
                    f"{float(data['wind_speed']):.1f} km/h",
                )

                st.metric(
                    "Precipitations",
                    f"{float(data['precipitation']):.2f} mm",
                )

                st.metric(
                    "Pression",
                    f"{float(data['surface_pressure']):.1f} hPa",
                )

                st.caption(
                    f"Mesure UTC : {data['observed_at']}"
                )

        st.divider()

        st.subheader("Classement des temperatures")

        ranking = get_temperature_ranking(client)

        if ranking:

            df = pd.DataFrame(
                [
                    {
                        "Ville": STATION_NAMES.get(
                            station_id,
                            station_id,
                        ),
                        "Temperature": temperature,
                    }
                    for station_id, temperature in ranking
                ]
            )

            figure = px.bar(
                df,
                x="Ville",
                y="Temperature",
                color="Temperature",
                text_auto=".1f",
                color_continuous_scale="RdYlBu_r",
                labels={
                    "Temperature": "Temperature (°C)"
                },
            )

            st.plotly_chart(
                figure,
                use_container_width=True,
            )

        else:

            st.info("Classement en attente de donnees.")

    except Exception:

        st.error("Impossible de lire les donnees Redis.")

    finally:

        if client is not None:
            client.close()


st.title("🌦️ Weather Data Pipeline")

st.caption(
    "Open-Meteo · Kafka · PostgreSQL · Redis · Streamlit"
)

st.sidebar.title("Navigation")

page = st.sidebar.radio(
    "Choisir une vue",
    ["Historique", "Temps reel"],
)

st.sidebar.divider()

st.sidebar.markdown(
    """
    **Projet final**

    Bases de donnees relationnelles et NoSQL

    Master 1 Informatique

    2026-2027
    """
)

if page == "Historique":

    show_history()

else:

    show_live()
