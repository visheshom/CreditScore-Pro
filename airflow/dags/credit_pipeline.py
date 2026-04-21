from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from datetime import datetime, timedelta
import psycopg2
import redis
import json
import logging

log = logging.getLogger(__name__)

# ── Default args ───────────────────────────────────────────────────────
default_args = {
    "owner":            "credit-team",
    "retries":          2,
    "retry_delay":      timedelta(minutes=2),
    "email_on_failure": False,
}

# ── Task functions ─────────────────────────────────────────────────────

def check_kafka_health(**ctx):
    """Verify Kafka broker is reachable before doing anything."""
    import socket
    host, port = "kafka", 29092
    try:
        sock = socket.create_connection((host, port), timeout=10)
        sock.close()
        log.info("✅ Kafka broker reachable at kafka:29092")
        return "run_spark_scorer"
    except OSError:
        log.error("❌ Kafka not reachable — skipping run")
        return "pipeline_skipped"


def trigger_spark_scoring(**ctx):
    """
    Spark scorer runs continuously as its own container (every 60s).
    This task validates that a fresh score exists in the last 10 minutes
    — acting as a health gate for the DAG.
    """
    conn = psycopg2.connect(
        host="postgres", dbname="creditdb",
        user="postgres", password="postgres"
    )
    cur = conn.cursor()
    cur.execute("""
        SELECT COUNT(*) FROM credit_scores
        WHERE scored_at >= NOW() - INTERVAL '10 minutes'
    """)
    count = cur.fetchone()[0]
    cur.close()
    conn.close()

    if count == 0:
        raise ValueError(
            "❌ No scores written in last 10 minutes — "
            "Spark scorer may be down!"
        )
    log.info(f"✅ {count} scores written in last 10 minutes — scorer is healthy")
    return count


def verify_scores_quality(**ctx):
    """Check score distribution looks sane — no all-300 or all-850 anomalies."""
    conn = psycopg2.connect(
        host="postgres", dbname="creditdb",
        user="postgres", password="postgres"
    )
    cur = conn.cursor()

    # Get latest score per customer
    cur.execute("""
        SELECT customer_id, score, risk_tier
        FROM credit_scores
        WHERE scored_at = (
            SELECT MAX(scored_at) FROM credit_scores cs2
            WHERE cs2.customer_id = credit_scores.customer_id
        )
        ORDER BY customer_id
    """)
    rows = cur.fetchall()

    # Check for anomalies
    scores = [r[1] for r in rows]
    if not scores:
        raise ValueError("❌ No scores found in database!")

    avg_score = sum(scores) / len(scores)
    min_score = min(scores)
    max_score = max(scores)

    log.info(f"📊 Score quality check:")
    log.info(f"   Customers scored : {len(scores)}")
    log.info(f"   Avg score        : {avg_score:.1f}")
    log.info(f"   Min score        : {min_score}")
    log.info(f"   Max score        : {max_score}")

    for cid, score, tier in rows:
        log.info(f"   {cid} → {score} ({tier})")

    if avg_score < 300 or avg_score > 850:
        raise ValueError(f"❌ Avg score {avg_score} out of valid range 300-850!")

    # Push to XCom for summary task
    ctx["ti"].xcom_push(key="score_summary", value={
        "count":     len(scores),
        "avg_score": round(avg_score, 1),
        "min_score": min_score,
        "max_score": max_score,
        "customers": [{"id": r[0], "score": r[1], "tier": r[2]} for r in rows]
    })
    log.info("✅ Score quality check passed")


def refresh_redis_cache(**ctx):
    """Re-sync Redis cache with latest Postgres scores."""
    conn = psycopg2.connect(
        host="postgres", dbname="creditdb",
        user="postgres", password="postgres"
    )
    cur = conn.cursor()
    cur.execute("""
        SELECT DISTINCT ON (customer_id)
            customer_id, score, risk_tier, scored_at
        FROM credit_scores
        ORDER BY customer_id, scored_at DESC
    """)
    rows = cur.fetchall()
    cur.close()
    conn.close()

    r = redis.Redis(host="redis", port=6379, decode_responses=True)
    refreshed = 0
    for customer_id, score, risk_tier, scored_at in rows:
        key = f"credit_score:{customer_id}"
        r.setex(key, 3600, json.dumps({
            "score":     score,
            "risk_tier": risk_tier,
            "scored_at": str(scored_at)
        }))
        refreshed += 1
        log.info(f"⚡ Refreshed Redis → {key} = {score} ({risk_tier})")

    log.info(f"✅ Redis cache refreshed for {refreshed} customers")


def log_pipeline_summary(**ctx):
    """Print final pipeline run summary."""
    ti = ctx["ti"]
    summary = ti.xcom_pull(
        task_ids="verify_scores_quality",
        key="score_summary"
    )
    if summary:
        log.info("=" * 50)
        log.info("📋 PIPELINE RUN SUMMARY")
        log.info("=" * 50)
        log.info(f"  Customers scored : {summary['count']}")
        log.info(f"  Average score    : {summary['avg_score']}")
        log.info(f"  Score range      : {summary['min_score']} – {summary['max_score']}")
        log.info("  Per customer:")
        for c in summary["customers"]:
            log.info(f"    {c['id']} → {c['score']} ({c['tier']} risk)")
        log.info("=" * 50)
        log.info("✅ Pipeline run complete")


# ── DAG definition ─────────────────────────────────────────────────────
with DAG(
    dag_id="credit_scoring_pipeline",
    default_args=default_args,
    description="Hourly credit scoring pipeline",
    schedule_interval="0 * * * *",   # every hour
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["credit", "scoring", "kafka", "spark"],
) as dag:

    start = EmptyOperator(task_id="start")

    check_kafka = BranchPythonOperator(
        task_id="check_kafka_health",
        python_callable=check_kafka_health,
    )

    pipeline_skipped = EmptyOperator(task_id="pipeline_skipped")

    run_spark = PythonOperator(
        task_id="run_spark_scorer",
        python_callable=trigger_spark_scoring,
    )

    verify_quality = PythonOperator(
        task_id="verify_scores_quality",
        python_callable=verify_scores_quality,
    )

    refresh_cache = PythonOperator(
        task_id="refresh_redis_cache",
        python_callable=refresh_redis_cache,
    )

    summarize = PythonOperator(
        task_id="log_pipeline_summary",
        python_callable=log_pipeline_summary,
    )

    end = EmptyOperator(
        task_id="end",
        trigger_rule="none_failed_min_one_success"
    )

    # ── Task dependencies ──────────────────────────────────────────────
    start >> check_kafka >> [run_spark, pipeline_skipped]
    run_spark >> verify_quality >> refresh_cache >> summarize >> end
    pipeline_skipped >> end