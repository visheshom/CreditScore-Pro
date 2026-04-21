# CreditScore Pro — Real-Time Customer Credit Scoring System

A fully containerized, end-to-end data engineering pipeline that ingests customer
financial events in real time, computes credit scores using Apache Spark, stores
results in PostgreSQL and Redis, orchestrates workflows with Apache Airflow, and
visualizes everything through a React dashboard and Apache Superset.

---

## Architecture
Data Sources (simulated)
│
▼
┌───────────────┐     ┌─────────────────────────────────────────┐
│ Kafka Producer│────▶│           Apache Kafka                  │
│ (20 customers)│     │  topics: transactions, payment_events,  │
└───────────────┘     │           profiles                      │
└──────────────┬──────────────────────────┘
│
▼
┌──────────────────────────┐
│      Apache Spark         │
│  - Cleanse & validate     │
│  - Feature engineering    │
│  - Score computation      │
│    (300–850 CIBIL range)  │
└──────┬───────────┬────────┘
│           │
┌────────▼──┐   ┌────▼──────┐   ┌─────────────┐
│ PostgreSQL│   │   Redis   │   │ Parquet Lake│
│ (scores,  │   │  (cache,  │   │ (archive)   │
│  history) │   │   TTL 1h) │   └─────────────┘
└─────┬─────┘   └───────────┘
│
┌───────────┼───────────────┐
│           │               │
┌────────▼───┐  ┌────▼──────┐  ┌────▼──────┐
│  Airflow   │  │  React    │  │ Superset  │
│  DAG       │  │ Dashboard │  │ Analytics │
│ (hourly)   │  │ :3000     │  │ :8088     │
└────────────┘  └───────────┘  └───────────┘

---

## Tech Stack

| Layer         | Technology              | Purpose                              |
|---------------|-------------------------|--------------------------------------|
| Ingestion     | Apache Kafka 7.6        | Real-time event streaming            |
| Processing    | Apache Spark 3.5        | Feature engineering + scoring        |
| Storage       | PostgreSQL 15           | Persistent score + transaction store |
| Cache         | Redis 7                 | Low-latency score serving            |
| Orchestration | Apache Airflow 2.8      | Pipeline scheduling + monitoring     |
| Frontend      | React 18 + FastAPI      | Live dashboard + REST API            |
| Analytics     | Apache Superset 3.1     | BI charts and dashboards             |
| Container     | Docker Compose          | One-command deployment               |

---

## Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop) (with WSL2 on Windows)
- 8GB RAM minimum allocated to Docker
- 10GB free disk space

---

## Running the Project

### 1. Clone / unzip the project

```bash
cd credit-scoring
```

### 2. Start all services

```bash
docker compose up --build -d
```

First run takes **10–15 minutes** — it downloads all images and builds
the Spark and producer containers. Subsequent starts take under 60 seconds.

### 3. Verify everything is running

```bash
docker compose ps
```

All services should show `Up`.

---

## Accessing the Services

| Service              | URL                        | Credentials          |
|----------------------|----------------------------|----------------------|
| React Dashboard      | http://localhost:3000      | —                    |
| FastAPI (REST API)   | http://localhost:8000/docs | —                    |
| Apache Airflow       | http://localhost:8081      | admin / admin123     |
| Apache Superset      | http://localhost:8088      | admin / admin123     |
| Spark Master UI      | http://localhost:8082      | —                    |
| PostgreSQL           | localhost:5432             | postgres / postgres  |
| Redis                | localhost:6379             | —                    |

---

## How It Works

### 1. Event Ingestion (Kafka)
The producer container simulates 20 customers generating financial events
continuously — transactions, payment history, and profile updates — publishing
them to three Kafka topics at randomized intervals.

### 2. Feature Engineering + Scoring (Spark)
A Spark job consumes all three Kafka topics, engineers six feature groups per
customer, and computes a credit score in the 300–850 range (matching India's
CIBIL scoring standard):

| Feature Group        | Weight  | Signals used                        |
|----------------------|---------|-------------------------------------|
| Payment history      | High    | Late payments, defaults, days overdue|
| Credit utilization   | High    | Utilization ratio                   |
| Transaction behavior | Medium  | Volume, failed transaction ratio    |
| Debt burden          | Medium  | Number of existing loans            |
| Income level         | Low     | Monthly income band                 |
| Employment type      | Low     | Salaried / business / unemployed    |

Scores are classified into risk tiers:

| Tier       | Score range | Meaning                  |
|------------|-------------|--------------------------|
| LOW        | 750 – 850   | Excellent creditworthiness|
| MEDIUM     | 650 – 749   | Good, minor concerns      |
| HIGH       | 500 – 649   | Elevated risk             |
| VERY_HIGH  | 300 – 499   | Poor creditworthiness     |

### 3. Storage
- **PostgreSQL** stores all scored records with full history — every scoring
  run appends a new row, enabling trend analysis.
- **Redis** caches the latest score per customer with a 1-hour TTL for
  sub-millisecond API responses.

### 4. Orchestration (Airflow)
The `credit_scoring_pipeline` DAG runs hourly and chains four tasks:
1. `check_kafka_health` — verifies broker is reachable
2. `run_spark_scorer` — confirms fresh scores exist in Postgres
3. `verify_scores_quality` — validates score range (300–850)
4. `refresh_redis_cache` — syncs Redis with latest Postgres scores

### 5. Dashboard (React)
The React frontend polls the FastAPI backend every 30 seconds and displays:
- Summary stat cards (total customers, average score, high-risk count)
- Customer table with score bars and risk tier badges
- Click-through score history chart per customer (line chart)
- Risk distribution donut chart

### 6. Analytics (Superset)
Apache Superset connects directly to PostgreSQL for ad-hoc SQL queries,
chart building, and executive dashboards.

---

## Project Structure
credit-scoring/
├── docker-compose.yml          # Orchestrates all 11 services
├── .env                        # Environment variables
│
├── producer/                   # Kafka event producer
│   ├── Dockerfile
│   ├── producer.py             # Simulates 20 customer event streams
│   └── requirements.txt
│
├── spark/                      # Spark processing engine
│   ├── Dockerfile
│   ├── entrypoint.sh
│   ├── scoring_job.py          # Feature engineering + credit scoring
│   └── requirements.txt
│
├── airflow/
│   └── dags/
│       └── credit_pipeline.py  # Hourly orchestration DAG
│
├── postgres/
│   └── init.sql                # Schema + 20 customer seed data
│
└── frontend/
├── Dockerfile              # React app
├── package.json
├── public/
│   └── index.html
├── src/
│   ├── index.js
│   └── App.js              # Main dashboard component
└── api/
├── Dockerfile          # FastAPI backend
├── main.py             # REST API endpoints
└── requirements.txt

---

## API Endpoints

| Method | Endpoint                              | Description                    |
|--------|---------------------------------------|--------------------------------|
| GET    | `/`                                   | Health check                   |
| GET    | `/customers`                          | All customers with latest score|
| GET    | `/customers/{id}/history`             | Score history for one customer |
| GET    | `/customers/{id}/cache`               | Redis cached score             |
| GET    | `/stats`                              | Aggregate pipeline statistics  |

Full interactive docs at **http://localhost:8000/docs**

---

## Stopping the Project

```bash
# Stop all containers (keeps data)
docker compose down

# Stop and delete all data volumes (full reset)
docker compose down -v
```

---

## Key Design Decisions

**Why Kafka?** Decouples event producers from consumers. If Spark goes down,
events queue up in Kafka and are processed when it recovers — no data loss.

**Why Spark in local mode?** For a single-node development environment, local
mode gives all the Spark DataFrame and SQL APIs without requiring a cluster.
In production this would point to a real Spark cluster or EMR.

**Why Redis?** The React dashboard refreshes every 30 seconds. Hitting
PostgreSQL for every frontend request would be wasteful — Redis serves the
latest score in under 1ms.

**Why Airflow?** Even though Spark runs continuously, Airflow provides the
health-check layer — it verifies the pipeline is actually producing results,
alerts on failure, and gives a visual audit trail of every run.

---

## Built With

- Apache Kafka + Zookeeper (Confluent)
- Apache Spark 3.5.1
- Apache Airflow 2.8.1
- Apache Superset 3.1.0
- PostgreSQL 15
- Redis 7
- FastAPI 0.109
- React 18 + Recharts
- Docker + Docker Compose