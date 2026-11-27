"""Interactive Streamlit dashboard for the Earthquake & Weather Intelligence Platform.

Reads Gold Star Schema Delta tables using ``deltalake`` and visualizes:
- Global earthquake geographic distribution
- Magnitude distribution & depth categories
- Temporal earthquake trends
- Associated Open-Meteo weather observation snapshots
"""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st
from deltalake import DeltaTable

from src.config import (
    GOLD_DIM_DATE_PATH,
    GOLD_DIM_LOCATION_PATH,
    GOLD_DIM_WEATHER_PATH,
    GOLD_FACT_EARTHQUAKE_PATH,
)

st.set_page_config(
    page_title="Earthquake & Weather Intelligence Platform",
    page_icon="🌍",
    layout="wide",
)


@st.cache_data(ttl=60)
def load_gold_star_schema() -> pd.DataFrame:
    """Load and join Gold Delta tables into an analytical DataFrame."""
    required = [
        GOLD_FACT_EARTHQUAKE_PATH,
        GOLD_DIM_DATE_PATH,
        GOLD_DIM_LOCATION_PATH,
        GOLD_DIM_WEATHER_PATH,
    ]
    missing = [str(p) for p in required if not Path(p).exists()]
    if missing:
        raise FileNotFoundError(
            "Gold Delta tables not found. Run `python3 -m src.pipeline --sample` "
            f"or `python3 -m src.pipeline` first. Missing: {missing}"
        )

    fact = DeltaTable(str(GOLD_FACT_EARTHQUAKE_PATH)).to_pandas()
    dim_date = DeltaTable(str(GOLD_DIM_DATE_PATH)).to_pandas()
    dim_loc = DeltaTable(str(GOLD_DIM_LOCATION_PATH)).to_pandas()
    dim_wx = DeltaTable(str(GOLD_DIM_WEATHER_PATH)).to_pandas()

    df = (
        fact.merge(dim_date, on="date_key", how="left")
        .merge(dim_loc, on="location_key", how="left")
        .merge(dim_wx, on="weather_key", how="left", suffixes=("", "_wx"))
    )
    df["event_timestamp_utc"] = pd.to_datetime(df["event_timestamp_utc"], utc=True)
    df["full_date"] = pd.to_datetime(df["full_date"])
    return df


def main() -> None:
    st.title("Earthquake & Weather Intelligence Platform")
    st.caption(
        "Medallion Lakehouse Analytics (USGS FDSN GeoJSON + Open-Meteo API | PySpark & Delta Lake)"
    )

    st.info(
        "**Data Provenance Note:** Open-Meteo weather metrics represent a **current weather "
        "snapshot at API ingestion time**, not historical weather at the exact earthquake event time."
    )

    try:
        df = load_gold_star_schema()
    except FileNotFoundError as exc:
        st.error(str(exc))
        st.stop()

    if df.empty:
        st.warning("No earthquake records available in the Gold layer.")
        st.stop()

    # Sidebar filters
    st.sidebar.header("Filters")
    min_mag = float(df["magnitude"].min())
    max_mag = float(df["magnitude"].max())
    if min_mag < max_mag:
        mag_range = st.sidebar.slider(
            "Magnitude Range",
            min_value=min_mag,
            max_value=max_mag,
            value=(min_mag, max_mag),
            step=0.1,
        )
    else:
        mag_range = (min_mag, max_mag)

    depth_cats = sorted(df["depth_category"].dropna().unique().tolist())
    selected_depths = st.sidebar.multiselect(
        "Depth Category", options=depth_cats, default=depth_cats
    )

    regions = sorted(df["region"].dropna().unique().tolist())
    selected_regions = st.sidebar.multiselect(
        "Region", options=regions, default=regions
    )

    wx_conditions = sorted(df["weather_condition"].dropna().unique().tolist())
    selected_wx = st.sidebar.multiselect(
        "Weather Condition (Snapshot)", options=wx_conditions, default=wx_conditions
    )

    filtered = df[
        df["magnitude"].between(mag_range[0], mag_range[1])
        & df["depth_category"].isin(selected_depths)
        & df["region"].isin(selected_regions)
        & df["weather_condition"].isin(selected_wx)
    ].copy()

    # KPI metrics
    col1, col2, col3, col4, col5 = st.columns(5)
    col1.metric("Total Earthquakes", f"{len(filtered):,}")
    col2.metric(
        "Max Magnitude",
        f"{filtered['magnitude'].max():.1f}" if not filtered.empty else "N/A",
    )
    col3.metric(
        "Avg Depth (km)",
        f"{filtered['depth_km'].mean():.1f}" if not filtered.empty else "N/A",
    )
    col4.metric("Tsunami Alerts", f"{int(filtered['tsunami_flag'].sum()):,}")
    wx_cov = (
        100.0 * (filtered["weather_key"] != "UNKNOWN").mean()
        if not filtered.empty
        else 0.0
    )
    col5.metric("Weather Coverage", f"{wx_cov:.0f}%")

    if filtered.empty:
        st.warning("No records match the selected filters.")
        st.stop()

    # Row 1: Global Map & Magnitude Distribution
    left, right = st.columns([3, 2])
    with left:
        st.subheader("Global Earthquake Locations")
        fig_map = px.scatter_geo(
            filtered,
            lat="latitude",
            lon="longitude",
            size="magnitude",
            color="magnitude",
            hover_name="place",
            hover_data={
                "magnitude": ":.1f",
                "depth_km": ":.1f",
                "weather_condition": True,
                "temperature_c": ":.1f",
                "latitude": ":.3f",
                "longitude": ":.3f",
            },
            color_continuous_scale="YlOrRd",
            projection="natural earth",
        )
        fig_map.update_layout(margin=dict(l=0, r=0, t=10, b=0), height=420)
        st.plotly_chart(fig_map, use_container_width=True)

    with right:
        st.subheader("Magnitude Distribution")
        fig_hist = px.histogram(
            filtered,
            x="magnitude",
            color="magnitude_category",
            nbins=15,
            labels={"magnitude": "Magnitude", "count": "Event Count"},
        )
        fig_hist.update_layout(margin=dict(l=0, r=0, t=10, b=0), height=420)
        st.plotly_chart(fig_hist, use_container_width=True)

    # Row 2: Temporal Trends & Weather Observations
    left2, right2 = st.columns(2)
    with left2:
        st.subheader("Daily Earthquake Trends")
        daily = (
            filtered.groupby("full_date", as_index=False)
            .agg(event_count=("event_id", "count"), avg_mag=("magnitude", "mean"))
            .sort_values("full_date")
        )
        fig_trend = px.bar(
            daily,
            x="full_date",
            y="event_count",
            text="event_count",
            labels={"full_date": "Date (UTC)", "event_count": "Earthquake Count"},
        )
        fig_trend.update_layout(margin=dict(l=0, r=0, t=10, b=0), height=360)
        st.plotly_chart(fig_trend, use_container_width=True)

    with right2:
        st.subheader("Weather Snapshot at Epicenters")
        wx_valid = filtered[filtered["weather_key"] != "UNKNOWN"]
        if wx_valid.empty:
            st.info("No Open-Meteo weather observations in the current selection.")
        else:
            fig_wx = px.scatter(
                wx_valid,
                x="temperature_c",
                y="wind_speed_kmh",
                size="magnitude",
                color="weather_condition",
                hover_name="place",
                labels={
                    "temperature_c": "Temperature (°C)",
                    "wind_speed_kmh": "Wind Speed (km/h)",
                },
            )
            fig_wx.update_layout(margin=dict(l=0, r=0, t=10, b=0), height=360)
            st.plotly_chart(fig_wx, use_container_width=True)

    # Detailed Table
    st.subheader("Earthquake & Associated Weather Observations")
    display_cols = [
        "event_id",
        "event_timestamp_utc",
        "place",
        "region",
        "magnitude",
        "magnitude_category",
        "depth_km",
        "depth_category",
        "weather_condition",
        "temperature_c",
        "relative_humidity_pct",
        "wind_speed_kmh",
        "surface_pressure_hpa",
    ]
    st.dataframe(
        filtered[display_cols].sort_values("event_timestamp_utc", ascending=False),
        use_container_width=True,
        hide_index=True,
    )


if __name__ == "__main__":
    main()
