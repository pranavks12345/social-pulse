# Social Pulse

**A real-time social media analytics pipeline.** Social Pulse continuously scrapes Reddit and Hacker News, streams posts through Kafka, scores them with NLP (sentiment, topics, entities, and viral potential), models the results with dbt, and serves them through an API, a live dashboard, and monitoring.

## Highlights

- **Streaming, not batch.** Scrapers publish to Kafka topics, and consumers process posts as they arrive.
- **NLP enrichment.** VADER sentiment, topic and keyword extraction, named entities, and a viral-potential predictor.
- **Modeled analytics.** dbt builds staging, intermediate, and mart tables for daily trends, hourly sentiment, and top posts.
- **Orchestrated scraping.** Prefect flows run quick, hourly, and daily scrapes, with retries on failure.
- **Live access.** A FastAPI service with REST endpoints and a WebSocket feed, plus a Streamlit dashboard.
- **Production setup.** Containerized with Docker Compose, with Prometheus and Grafana monitoring and Terraform for AWS.

## Architecture

```
Reddit / Hacker News
        │  scrapers (async, rate-limited)
        ▼
Kafka topics ──► consumer ──► NLP pipeline ──► PostgreSQL ──► dbt models
                                                   │
                                  ┌────────────────┼─────────────────┐
                                  ▼                ▼                 ▼
                             FastAPI + WS     Streamlit dashboard   Prometheus / Grafana
```

## Quick start

### Option 1: Docker (recommended)

```bash
docker-compose up -d
```

| Service | URL |
|---|---|
| Dashboard | http://localhost:8501 |
| API | http://localhost:8000 |
| Kafka UI | http://localhost:8080 |
| Grafana | http://localhost:3000 |
| Prometheus | http://localhost:9090 |

### Option 2: Local development

```bash
pip install -r requirements.txt
python -m spacy download en_core_web_sm
python scripts/setup.py       # first scrape
python scripts/run.py         # dashboard
```

## API

| Endpoint | Purpose |
|---|---|
| `GET /posts` | Recent analyzed posts |
| `GET /trending` | Trending topics |
| `GET /stats` | Aggregate statistics |
| `GET /search` | Search posts |
| `GET /sentiment/timeline` | Sentiment over time |
| `GET /viral` | Posts ranked by predicted virality |
| `WS /ws` | Real-time updates |
| `POST /webhook/new-post` | Push a new post into the pipeline |

## Data models

dbt organizes the warehouse in three layers:

- **Staging:** `stg_posts` cleans raw posts.
- **Intermediate:** `int_post_metrics` computes per-post metrics.
- **Marts:** `mart_daily_trends`, `mart_hourly_sentiment`, and `mart_top_posts`, which feed the dashboard and API.

## Repository layout

| Path | Contents |
|---|---|
| `scrapers/` | Reddit, Hacker News, and streaming scrapers |
| `kafka/` | Topic setup, producer, and consumer |
| `nlp/` | Sentiment, topic, entity, and viral-prediction pipeline |
| `dbt/` | Staging, intermediate, and mart models |
| `orchestration/` | Prefect flows for scheduled scraping |
| `api/` | FastAPI service with WebSocket support |
| `dashboard/` | Streamlit app |
| `database/` | Schema and SQLAlchemy models |
| `docker/`, `docker-compose.yml` | Container definitions |
| `monitoring/` | Prometheus config and Grafana provisioning |
| `infra/` | Terraform for AWS |

## Deploy to AWS

```bash
cd infra
terraform init
terraform plan
terraform apply
```

This provisions a VPC with public and private subnets, an ECS Fargate cluster, RDS PostgreSQL, ElastiCache Redis, ECR repositories, and CloudWatch logging.

## Tech stack

Python, aiohttp, Kafka, spaCy, VADER, PostgreSQL, Redis, dbt, FastAPI, WebSocket, Streamlit, Plotly, Prefect, Prometheus, Grafana, Docker, Terraform, AWS (ECS, RDS, MSK).

## Author

Pranav Kumarsubha · [LinkedIn](https://linkedin.com/in/pranav-kumarsubha) · [GitHub](https://github.com/pranavks12345)
