import pandas as pd
import plotly.express as px
import psycopg2
import streamlit as st

st.set_page_config(page_title="Clima México - Data Warehouse", page_icon="🌤️"),

st.title("🌤️ Monitoreo Climático de México - Data Warehouse")
st.caption("Pipeline: Open-Meteo REST API -> Apache Airflow -> PySpark -> PostgreSQL -> Streamlit")

COORDS = {
    "Irapuato": (20.6767, -101.3563),
    "Leon": (21.1221, -101.6826),
    "San Francisco del Rincon": (21.0184, -101.8552),
    "Morelia": (19.7008, -101.1844),
    "Acapulco": (16.84942, -99.90891),
    "CDMX": (19.4326, -99.1332),
    "Guadalajara": (20.6597, -103.3496),
    "Monterrey": (25.6866, -100.3161),
}

@st.cache_data(ttl=60)
def cargar_datos():
    conn = psycopg2.connect(
        host="postgres-dw",
        database="weather_dw",
        user="data_eng",
        password="data_eng",
        port=5432,
    )
    query = """
        SELECT DISTINCT ON (ciudad)
            fecha_extracción, ciudad, estado, temperatura_c, 
            temperature_f, velocidad_viento_kmh, categoria_clima, alerta_viento
        FROM clima_ciudades
        ORDER BY ciudad, fecha_extracción DESC;
    """

    df = pd.read_sql(query, conn)
    conn.close()
    return df

try:
    df = cargar_datos()

    if df.empty:
        st.warning("Aun no hay datos en PostgreSQL, Ejecuta el DAG en Airflow primero.")
    else:
        ciudad_mas_calida = df.loc[df["temperatura_c"].idxmax()]
        ciudad_mas_fria = df.loc[df["temperatura_c"].idxmin()]
        viento_max = df.loc[df["velocidad_viento_kmh"].idxmax()]

        col1, col2, col3, col4 = st.columns(4)
        col1.metric("🔥 Ciudad Más Cálida", ciudad_mas_calida["ciudad"], f"{ciudad_mas_calida['temperatura_c']} °C")
        col2.metric("❄️ Ciudad Más Fresca", ciudad_mas_fria["ciudad"], f"{ciudad_mas_fria['temperatura_c']} °C")
        col3.metric("💨 Mayor Viento", viento_max["ciudad"], f"{viento_max['velocidad_viento_kmh']} km/h")
        col4.metric("🏙️ Ciudades Monitoreadas", len(df), str(df["fecha_extracción"].max()))


        st.divider()

        # 2. Charts Row: Bar Chart + Interactive Map
        left_col, right_col = st.columns(2)

        with left_col:
            st.subheader("Temperatura Actual por Ciudad (°C)")
            fig = px.bar(
                df.sort_values("temperatura_c", ascending=False),
                x="ciudad",
                y="temperatura_c",
                color="categoria_clima",
                text="temperatura_c",
                color_discrete_map={"Caluroso": "#EF553B", "Templado": "#00CC96", "Frio": "#636EFA"},
                labels={"ciudad": "Ciudad", "temperatura_c": "Temperatura (°C)", "categoria_clima": "Categoría"},
            )
            fig.update_traces(texttemplate="%{text}°C", textposition="outside")
            st.plotly_chart(fig, use_container_width=True)

        with right_col:
            st.subheader("Mapa de Estaciones")
            df["lat"] = df["ciudad"].map(lambda c: COORDS.get(c, (None, None))[0])
            df["lon"] = df["ciudad"].map(lambda c: COORDS.get(c, (None, None))[1])

            st.map(df.dropna(subset=["lat", "lon"]), zoom=4)

        # 3. Filterable Data Warehouse Table
        st.subheader("📋 Registros del Data Warehouse (PostgreSQL)")
        estados = ["Todos"] + sorted(df["estado"].unique().tolist())
        estado_sel = st.selectbox("Filtrar por Estado:", estados)
        df_filtrado = df if estado_sel == "Todos" else df[df["estado"] == estado_sel]
        st.dataframe(df_filtrado.drop(columns=["lat", "lon"]), use_container_width=True, hide_index=True)

except Exception as e:
    st.error(f"Error conectando a PostgreSQL: {e}")
        