from datetime import datetime, timedelta
import pandas as pd
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, round as spark_round, when

# cities to monitor
CIUDADES = [
        {"ciudad": "Irapuato", "estado": "Guanajuato", "lat": 20.6767, "lon": -101.3563},
        {"ciudad": "Leon", "estado": "Guanajuato", "lat": 21.1221, "lon": -101.6826},
        {"ciudad": "San Francisco del Rincon", "estado": "Guanajuato", "lat": 21.0184, "lon": -101.8552},
        {"ciudad": "Morelia", "estado": "Michoacan", "lat": 19.7008, "lon": -101.1844},
        {"ciudad": "Acapulco", "estado": "Guerrero", "lat": 16.84942, "lon": -99.90891},
        {"ciudad": "CDMX", "estado": "Ciudad de Mexico", "lat": 19.4326, "lon": -99.1332},
        {"ciudad": "Guadalajara", "estado": "Jalisco", "lat": 20.6597, "lon": -103.3496},
        {"ciudad": "Monterrey", "estado": "Nuevo Leon", "lat": 25.6866, "lon": -100.3161},
]

RAW_CSV_PATH = "/opt/airflow/data/raw_weather.csv"

def extraer_clima_api():
    registros = []
    timestamp_actual = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    for item in CIUDADES:
        url = "https://" + "api.open-meteo.com" + "/v1/forecast"
        parametros = {
            "latitude": item["lat"],
            "longitude": item["lon"],
            "current_weather": "true",
        }
        print(f"Consultando {item['ciudad']} en {url}")
        response = requests.get(url, params=parametros, timeout=15)
        response.raise_for_status()
        clima = response.json()["current_weather"]


        registros.append({
            "fecha_extracción": timestamp_actual,
            "ciudad": item["ciudad"],
            "estado": item["estado"],
            "temperatura_c": clima["temperature"],
            "velocidad_viento_kmh": clima["windspeed"],
            "codigo_clima": clima["weathercode"],
        })

    # use pandas to structure and validate staging CSV
    df_pandas = pd.DataFrame(registros)
    df_pandas.to_csv(RAW_CSV_PATH, index=False)
    print(f"Extraidos {len(df_pandas)} registros exitosamente en {RAW_CSV_PATH}")

def transformar_y_cargar_postgres():
    # Initialize Spark with PostgreSQL JDBC driver installed in Dockerfile
    spark = (
        SparkSession.builder
        .appName("WeatherToPostgresDW")
        .config("spark.jars.packages", "org.postgresql:postgresql:42.7.4")
        .getOrCreate()
    )


    df_spark = spark.read.csv(RAW_CSV_PATH, header=True, inferSchema=True)

    # Pyspark transformations Fahrenheit conversion and business rules
    df_transformado = (
        df_spark
        .withColumn("temperature_f", spark_round((col("temperatura_c") * 9 / 5) + 32, 1))
        .withColumn(
            "categoria_clima",
            when(col("temperatura_c") >= 28, "Caluroso")
            .when(col("temperatura_c") >= 16, "Templado")
            .otherwise("Frio")   
        )            
        .withColumn(
            "alerta_viento",
            when(col("velocidad_viento_kmh") > 25, "Viento Fuerte")
            .otherwise("Normal")
        )     
    )

    #Load directly into PostgreSQL Data Warehouse (table: clima_ciudades)
    jdbc_url = "jdbc:postgresql://postgres-dw:5432/weather_dw"
    db_properties = {
        "user": "data_eng",
        "password": "data_eng",
        "driver": "org.postgresql.Driver",
    }

    df_transformado.write.jdbc(
        url=jdbc_url,
        table="clima_ciudades",
        mode="append",
        properties=db_properties,
    )

    print("Carga completa en PostgreSQL tabla: clima_ciudades")
    spark.stop()

default_args = {
    "owner": "data_engineer",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),

}

with DAG(
    dag_id="etl_clima_postgres_dw",
    default_args=default_args,
    description="ETL API Open-Meteo -> PySpark -> PostgreSQL Data Warehouse",
    schedule_interval="0 * * * *", # Runs every hour
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["pyspark", "postgresql", "etl", "api"],
) as dag:

    tarea_extraer = PythonOperator(
        task_id="extraer_clima_api",
        python_callable=extraer_clima_api,
    )

    tarea_cargar = PythonOperator(
        task_id="Transformar_y_cargar_postgres",
        python_callable=transformar_y_cargar_postgres,
    )

    tarea_extraer >> tarea_cargar