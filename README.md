# StreamAI: Real-Time AI Data Pipeline for Intelligent Traffic Analytics

An end-to-end streaming pipeline that ingests synthetic traffic events through Kafka, validates and
transforms them with Spark Structured Streaming, stores them in PostgreSQL, and serves congestion
predictions from a Random Forest model through FastAPI to a live Streamlit dashboard.

## 1. Problem Statement
Traffic operators need current congestion estimates, but raw sensor feeds are noisy, arrive
continuously and sometimes arrive corrupted. This project shows how to build a pipeline that
(1) ingests events in real time, (2) refuses to let bad data reach analytics without a trace, and
(3) turns clean data into predictions.

## 2. System Architecture
```
Traffic Generator -> Kafka -> Spark Structured Streaming -+-> PostgreSQL: traffic_clean
                                (validate + transform)    +-> PostgreSQL: traffic_rejected (dead letter)

PostgreSQL traffic_clean -> FastAPI (loads Random Forest model) -> Streamlit dashboard
```

## 3. Technologies
Python 3.10, Apache Kafka (KRaft), Apache Spark 3.5 Structured Streaming, PostgreSQL,
scikit-learn, FastAPI, Streamlit, Plotly, Docker Compose.

## 4. Data Pipeline
- **Generator:** rush-hour peaks, weekday/weekend demand, weather and per-location capacity.
- **Kafka:** events keyed by location (ordering per location); producer uses `acks=all`.
- **Spark:** parses JSON, enforces types, validates (location, weather, speed 0-150, count >= 0,
  temperature range, timestamp), adds `time_hour` and `day_of_week`. Checkpointing allows restarts.
- **Trustworthy processing:** invalid events go to `traffic_rejected` with a reason; nothing is
  silently dropped. Writes use `ON CONFLICT DO NOTHING`, so retried batches create no duplicates.
- **Sample run:** 789 clean rows, 84 rejected (invalid timestamp 26, location 21, vehicle count 19, speed 18)

## 5. Machine Learning
Random Forest (100 trees, depth 12) predicting congestion 0/1/2 (Low/Medium/High) from vehicle
count, speed, weather, temperature, hour, day of week and location. Encoding and model are saved
as one scikit-learn Pipeline, so training and serving use identical preprocessing.

## 6. Results
30,000 synthetic events, stratified 80/20 split.

| Metric | Score |
|---|---|
| Accuracy | 0.94 |
| Weighted precision / recall / F1 | 0.94 / 0.94 / 0.94 |
| F1 per class (Low / Medium / High) | 0.96 / 0.90 / 0.94 |

The confusion matrix has zero Low<->High errors: the model only confuses adjacent levels.
Top features: average speed (0.33), vehicle count (0.32), hour of day (0.10).

**Limitation (important):** labels come from a rule in the generator plus 7% random noise, so the
model is recovering that rule. These scores show the ML pipeline works end to end; they are not a
claim about real-world traffic accuracy. Real data would be the next step.

## 7. Screenshots
![Dashboard](docs/screenshots/dashboard_overview.png)
![Trends](docs/screenshots/dashboard_trends.png)
![Locations](docs/screenshots/dashboard_locations.png)
![Rejected events](docs/screenshots/psql_results.png)

The dashboard link is generated fresh on every run (Cloudflare quick tunnels are temporary), so see the screenshots above for a preview.

## 8. How to Run
**Docker (local):**
```bash
docker compose up --build
# Dashboard: http://localhost:8501   API docs: http://localhost:8000/docs
```
Docker setup is provided (`Dockerfile`, `docker-compose.yml`) but has not been validated locally. The pipeline was tested end to end on Google Colab using `scripts/colab_setup.sh` and `scripts/colab_run_all.sh`.

**Google Colab (how this project was tested):**

Run each cell in order in a new Colab notebook.

```python
# Cell 1: get the code
import os
os.chdir("/content")
!rm -rf StreamAI
!git clone https://github.com/Emaan-Shahid/StreamAI-Real-Time-AI-Data-Pipeline-for-Intelligent-Traffic-Analytics..git StreamAI
%cd /content/StreamAI
```
```python
# Cell 2: install Java, Kafka (KRaft) and PostgreSQL (3-5 min)
!bash scripts/colab_setup.sh
```
```python
# Cell 3: Python packages
!pip install -q pandas numpy scikit-learn joblib python-dotenv sqlalchemy psycopg2-binary pyspark==3.5.1 fastapi "uvicorn[standard]" streamlit plotly requests kafka-python-ng
```
```python
# Cell 4: train the model, start Spark, producer, API and dashboard (about 2 min)
!bash scripts/colab_run_all.sh
```

Cell 4 prints a `trycloudflare.com` link at the end. Open it to see the live dashboard.

**API:** `GET /health`, `POST /predict`, `GET /traffic/latest`, `GET /stats/locations`.

## 9. Future Improvements
- Replace synthetic data with real traffic data (e.g. open city sensors) and real labels
- Readiness checks instead of a fixed producer delay; run Spark on a cluster
- Model monitoring and drift detection; scheduled retraining
- Unit tests for the validation rules; schema registry for events
- Authentication and rate limiting on the API
