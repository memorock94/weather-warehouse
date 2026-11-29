# 🌤️ Mexico Weather & Wind Data Warehouse Pipeline

An end-to-end, containerized **Data Engineering ETL & Analytics Pipeline** built with **Python, Apache Airflow, PySpark, PostgreSQL, Streamlit, and Docker Compose**.

This pipeline ingests live meteorological data for 8 major cities across Mexico (**Irapuato, León, San Francisco del Rincón, Morelia, Acapulco, CDMX, Guadalajara, and Monterrey**), applies distributed transformations and business classification rules in **PySpark**, loads structured records into a **PostgreSQL Data Warehouse**, and visualizes real-time metrics on an interactive **Streamlit** dashboard.

---

## 🏗️ Architecture

```text
[Open-Meteo REST API]
         │
         ▼  (Python + Requests + Pandas)
[Raw CSV Staging (/data)]
         │
         ▼  (Apache Airflow Orchestration)
[PySpark Transformation Engine]
  • Celsius → Fahrenheit conversion
  • Temperature classification (Caluroso / Templado / Frío)
  • Wind alert rules (Viento Fuerte / Normal)
         │
         ▼  (PostgreSQL JDBC Driver)
[PostgreSQL Data Warehouse (weather_dw.clima_ciudades)]
         │
         ▼  (psycopg2 + Plotly)
[Streamlit Interactive Dashboard (localhost:8501)]
```

---

## 🛠️ Tech Stack

* **Orchestration:** Apache Airflow 2.10 (Dockerized)
* **Distributed Processing:** Apache PySpark (JDBC Data Warehouse writes)
* **Data Warehouse:** PostgreSQL 15 (Persistent Docker Volume)
* **Ingestion & Staging:** Python 3, Requests, Pandas
* **Visualization:** Streamlit, Plotly Express
* **Infrastructure:** Docker & Docker Compose (Multi-container network)

---

## 📂 Project Structure

```text
weather-warehouse-pipeline/
├── Dockerfile               # Custom Airflow + Java + PySpark image
├── docker-compose.yml       # Orchestrates Airflow, PostgreSQL, and Streamlit
├── dags/
│   └── weather_etl_dag.py   # Airflow DAG (API Extraction -> PySpark -> Postgres)
├── dashboard/
│   └── app.py               # Streamlit + Plotly live analytics dashboard
├── data/                    # Staging directory (ignored in Git)
├── .gitignore
└── README.md
```

---

## 🚀 How to Run Locally

1. **Clone the repository:**
   ```bash
   git clone https://github.com/memorock94/weather-warehouse.git
   cd weather-warehouse-pipeline
   ```

2. **Start all 3 containers (Airflow, PostgreSQL, Streamlit):**
   ```bash
   docker compose up --build -d
   ```

3. **Set Airflow Web UI credentials:**
   ```bash
   docker exec airflow-weather airflow users reset-password --username admin --password admin
   ```

4. **Trigger the ETL Pipeline:**
   * Open **Airflow** at `http://localhost:8080` (`admin` / `admin`).
   * Toggle **`etl_clima_postgres_dw`** **ON** and trigger a run.

5. **Explore the Data Warehouse & Dashboard:**
   * **Live Visual Dashboard:** Open `http://localhost:8501`
   * **Direct SQL Query (`psql`):**
     ```bash
     docker exec -it postgres-dw psql -U data_eng -d weather_dw -c "SELECT * FROM clima_ciudades ORDER BY temperatura_c DESC;"
     ```
