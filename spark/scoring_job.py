import json
import logging
import time
import redis
import psycopg2
from datetime import datetime, timedelta
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, avg, count, sum as spark_sum,
    when, window, max as spark_max
)
from pyspark.sql.types import (
    StructType, StructField, StringType,
    FloatType, IntegerType, TimestampType
)

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(message)s')
log = logging.getLogger(__name__)

# ── Schemas ────────────────────────────────────────────────────────────
transaction_schema = StructType([
    StructField("event_type",   StringType()),
    StructField("customer_id",  StringType()),
    StructField("amount",       FloatType()),
    StructField("category",     StringType()),
    StructField("status",       StringType()),
    StructField("merchant",     StringType()),
    StructField("event_time",   StringType()),
])

payment_schema = StructType([
    StructField("event_type",   StringType()),
    StructField("customer_id",  StringType()),
    StructField("payment_type", StringType()),
    StructField("amount",       FloatType()),
    StructField("days_overdue", IntegerType()),
    StructField("status",       StringType()),
    StructField("event_time",   StringType()),
])

profile_schema = StructType([
    StructField("event_type",           StringType()),
    StructField("customer_id",          StringType()),
    StructField("monthly_income",       IntegerType()),
    StructField("employment_type",      StringType()),
    StructField("existing_loans",       IntegerType()),
    StructField("credit_utilization",   FloatType()),
    StructField("event_time",           StringType()),
])

KAFKA_BOOTSTRAP    = "kafka:29092"
POSTGRES_URL       = "jdbc:postgresql://postgres:5432/creditdb"
POSTGRES_PROPS     = {"user": "postgres", "password": "postgres", "driver": "org.postgresql.Driver"}
REDIS_HOST         = "redis"
REDIS_PORT         = 6379


# ── Credit score formula ───────────────────────────────────────────────
def compute_score(
    avg_txn_amount,
    failed_txn_ratio,
    total_transactions,
    late_payment_ratio,
    defaulted_ratio,
    avg_days_overdue,
    credit_utilization,
    existing_loans,
    monthly_income,
    employment_type
):
    score = 600.0  # base score

    # 1. Transaction behaviour (max +80 / -80)
    if total_transactions >= 20:
        score += 40
    elif total_transactions >= 10:
        score += 20

    score -= failed_txn_ratio * 80

    # 2. Payment history (max +100 / -150) — highest weight
    score -= late_payment_ratio  * 100
    score -= defaulted_ratio     * 150
    score -= min(avg_days_overdue / 90, 1.0) * 50

    # 3. Credit utilization (max +50 / -80)
    if credit_utilization < 0.3:
        score += 50
    elif credit_utilization < 0.6:
        score += 20
    else:
        score -= 80

    # 4. Debt burden (max -60)
    score -= min(existing_loans * 10, 60)

    # 5. Income level (max +40)
    if monthly_income >= 100000:
        score += 40
    elif monthly_income >= 50000:
        score += 20
    elif monthly_income >= 25000:
        score += 10

    # 6. Employment type (max +30 / -20)
    employment_bonus = {
        "salaried":      30,
        "business":      20,
        "self_employed": 10,
        "unemployed":   -20
    }
    score += employment_bonus.get(employment_type, 0)

    # Clamp to 300–850
    return round(max(300, min(850, score)), 1)


def score_to_tier(score):
    if score >= 750:
        return "LOW"       # low risk
    elif score >= 650:
        return "MEDIUM"
    elif score >= 500:
        return "HIGH"
    else:
        return "VERY_HIGH"


# ── Write results to Postgres + Redis ─────────────────────────────────
def write_scores(scores: list):
    if not scores:
        return

    # PostgreSQL
    conn = psycopg2.connect(
        host="postgres", dbname="creditdb",
        user="postgres", password="postgres"
    )
    cur = conn.cursor()
    for s in scores:
        cur.execute("""
            INSERT INTO credit_scores (customer_id, score, risk_tier, scored_at)
            VALUES (%s, %s, %s, %s)
        """, (s["customer_id"], s["score"], s["risk_tier"], s["scored_at"]))
        log.info(f"💾 Postgres  → {s['customer_id']} score={s['score']} tier={s['risk_tier']}")
    conn.commit()
    cur.close()
    conn.close()

    # Redis cache (TTL 1 hour)
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    for s in scores:
        key = f"credit_score:{s['customer_id']}"
        r.setex(key, 3600, json.dumps({
            "score":     s["score"],
            "risk_tier": s["risk_tier"],
            "scored_at": s["scored_at"]
        }))
        log.info(f"⚡ Redis     → {key} cached for 1h")


# ── Batch processing (runs every 60s) ─────────────────────────────────
def run_batch(spark):
    log.info("🔄 Reading from Kafka topics...")

    def read_topic(topic, schema):
        return (
            spark.read
            .format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .load()
            .select(from_json(
                col("value").cast("string"), schema
            ).alias("data"))
            .select("data.*")
        )

    txn_df     = read_topic("transactions",   transaction_schema)
    pay_df     = read_topic("payment_events", payment_schema)
    profile_df = read_topic("profiles",       profile_schema)

    # ── Feature engineering ────────────────────────────────────────────

    # Transaction features
    txn_features = txn_df.groupBy("customer_id").agg(
        count("*").alias("total_transactions"),
        avg("amount").alias("avg_txn_amount"),
        (spark_sum(when(col("status") == "FAILED", 1).otherwise(0)) /
         count("*")).alias("failed_txn_ratio")
    )

    # Payment features
    pay_features = pay_df.groupBy("customer_id").agg(
        (spark_sum(when(col("status") == "LATE", 1).otherwise(0)) /
         count("*")).alias("late_payment_ratio"),
        (spark_sum(when(col("status") == "DEFAULTED", 1).otherwise(0)) /
         count("*")).alias("defaulted_ratio"),
        avg("days_overdue").alias("avg_days_overdue")
    )

    # Latest profile per customer
    profile_features = profile_df.groupBy("customer_id").agg(
        avg("monthly_income").alias("monthly_income"),
        avg("credit_utilization").alias("credit_utilization"),
        avg("existing_loans").alias("existing_loans"),
        spark_max("employment_type").alias("employment_type")
    )

    # ── Join all features ──────────────────────────────────────────────
    features = (
        txn_features
        .join(pay_features,     "customer_id", "left")
        .join(profile_features, "customer_id", "left")
        .fillna({
            "failed_txn_ratio":   0.0,
            "late_payment_ratio": 0.0,
            "defaulted_ratio":    0.0,
            "avg_days_overdue":   0.0,
            "credit_utilization": 0.3,
            "existing_loans":     0.0,
            "monthly_income":     30000,
            "employment_type":    "salaried"
        })
    )

    rows = features.collect()
    log.info(f"📊 Computing scores for {len(rows)} customers...")

    scores = []
    for row in rows:
        score = compute_score(
            avg_txn_amount      = row["avg_txn_amount"]      or 0,
            failed_txn_ratio    = row["failed_txn_ratio"]    or 0,
            total_transactions  = row["total_transactions"]  or 0,
            late_payment_ratio  = row["late_payment_ratio"]  or 0,
            defaulted_ratio     = row["defaulted_ratio"]     or 0,
            avg_days_overdue    = row["avg_days_overdue"]    or 0,
            credit_utilization  = row["credit_utilization"]  or 0.3,
            existing_loans      = int(row["existing_loans"]  or 0),
            monthly_income      = int(row["monthly_income"]  or 30000),
            employment_type     = row["employment_type"]     or "salaried"
        )
        scores.append({
            "customer_id": row["customer_id"],
            "score":       score,
            "risk_tier":   score_to_tier(score),
            "scored_at":   datetime.utcnow().isoformat()
        })

    write_scores(scores)
    return scores


# ── Entry point ────────────────────────────────────────────────────────
if __name__ == "__main__":
    log.info("⏳ Waiting for services to stabilize...")
    time.sleep(15)

    spark = (
        SparkSession.builder
        .appName("CreditScoringJob")
        .master("local[2]")
        .config("spark.jars.packages",
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,"
                "org.postgresql:postgresql:42.7.1")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.driver.host", "spark-scorer")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    log.info("✅ Spark session created")

    # Run every 60 seconds
    run_number = 0
    while True:
        run_number += 1
        log.info(f"\n{'='*50}\n🏃 Scoring run #{run_number}\n{'='*50}")
        try:
            scores = run_batch(spark)
            log.info(f"✅ Run #{run_number} complete — scored {len(scores)} customers")
            for s in scores:
                log.info(f"   {s['customer_id']} → {s['score']} ({s['risk_tier']} risk)")
        except Exception as e:
            log.error(f"❌ Run #{run_number} failed: {e}")
        log.info("😴 Sleeping 60s until next run...")
        time.sleep(60)