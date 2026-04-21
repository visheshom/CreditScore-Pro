from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
import psycopg2
import redis
import json

app = FastAPI(title="Credit Scoring API")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

def get_db():
    return psycopg2.connect(
        host="postgres", dbname="creditdb",
        user="postgres", password="postgres"
    )

def get_redis():
    return redis.Redis(host="redis", port=6379, decode_responses=True)


@app.get("/")
def root():
    return {"status": "ok", "service": "Credit Scoring API"}


@app.get("/customers")
def get_customers():
    conn = get_db()
    cur = conn.cursor()
    cur.execute("""
        SELECT c.customer_id, c.name, c.age, c.email,
               cs.score, cs.risk_tier, cs.scored_at
        FROM customers c
        LEFT JOIN LATERAL (
            SELECT score, risk_tier, scored_at
            FROM credit_scores
            WHERE customer_id = c.customer_id
            ORDER BY scored_at DESC LIMIT 1
        ) cs ON true
        ORDER BY c.customer_id
    """)
    rows = cur.fetchall()
    cur.close()
    conn.close()
    return [
        {
            "customer_id": r[0],
            "name":        r[1],
            "age":         r[2],
            "email":       r[3],
            "score":       float(r[4]) if r[4] else None,
            "risk_tier":   r[5],
            "scored_at":   str(r[6]) if r[6] else None,
        }
        for r in rows
    ]


@app.get("/customers/{customer_id}/history")
def get_score_history(customer_id: str):
    conn = get_db()
    cur = conn.cursor()
    cur.execute("""
        SELECT score, risk_tier, scored_at
        FROM credit_scores
        WHERE customer_id = %s
        ORDER BY scored_at DESC
        LIMIT 50
    """, (customer_id,))
    rows = cur.fetchall()
    cur.close()
    conn.close()
    return [
        {
            "score":     float(r[0]),
            "risk_tier": r[1],
            "scored_at": str(r[2])
        }
        for r in rows
    ]


@app.get("/customers/{customer_id}/cache")
def get_cached_score(customer_id: str):
    r = get_redis()
    key = f"credit_score:{customer_id}"
    val = r.get(key)
    if val:
        return {"source": "redis", "data": json.loads(val)}
    return {"source": "miss", "data": None}


@app.get("/stats")
def get_stats():
    conn = get_db()
    cur = conn.cursor()
    cur.execute("""
        SELECT
            COUNT(DISTINCT customer_id)                    AS total_customers,
            ROUND(AVG(score)::numeric, 1)                 AS avg_score,
            COUNT(*) FILTER (WHERE risk_tier = 'LOW')     AS low_risk,
            COUNT(*) FILTER (WHERE risk_tier = 'MEDIUM')  AS medium_risk,
            COUNT(*) FILTER (WHERE risk_tier = 'HIGH')    AS high_risk,
            COUNT(*) FILTER (WHERE risk_tier = 'VERY_HIGH') AS very_high_risk
        FROM (
            SELECT DISTINCT ON (customer_id)
                customer_id, score, risk_tier
            FROM credit_scores
            ORDER BY customer_id, scored_at DESC
        ) latest
    """)
    r = cur.fetchone()
    cur.execute("SELECT COUNT(*) FROM transactions")
    txn_count = cur.fetchone()[0]
    cur.close()
    conn.close()
    return {
        "total_customers": r[0],
        "avg_score":       float(r[1]) if r[1] else 0,
        "low_risk":        r[2],
        "medium_risk":     r[3],
        "high_risk":       r[4],
        "very_high_risk":  r[5],
        "total_transactions": txn_count
    }