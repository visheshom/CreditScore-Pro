import json
import time
import random
import logging
from datetime import datetime
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable
from faker import Faker

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(message)s')
log = logging.getLogger(__name__)
fake = Faker('en_IN')  # Indian locale for realistic data


CUSTOMER_PROFILES = {
    'C001': {'income': 85000,  'employment': 'salaried',      'risk': 'low'},
    'C002': {'income': 35000,  'employment': 'self_employed',  'risk': 'high'},
    'C003': {'income': 120000, 'employment': 'salaried',       'risk': 'low'},
    'C004': {'income': 28000,  'employment': 'unemployed',     'risk': 'very_high'},
    'C005': {'income': 65000,  'employment': 'business',       'risk': 'medium'},
    'C006': {'income': 95000,  'employment': 'salaried',       'risk': 'low'},
    'C007': {'income': 42000,  'employment': 'self_employed',  'risk': 'medium'},
    'C008': {'income': 150000, 'employment': 'business',       'risk': 'low'},
    'C009': {'income': 31000,  'employment': 'salaried',       'risk': 'high'},
    'C010': {'income': 78000,  'employment': 'salaried',       'risk': 'low'},
    'C011': {'income': 22000,  'employment': 'unemployed',     'risk': 'very_high'},
    'C012': {'income': 110000, 'employment': 'business',       'risk': 'low'},
    'C013': {'income': 55000,  'employment': 'salaried',       'risk': 'medium'},
    'C014': {'income': 38000,  'employment': 'self_employed',  'risk': 'high'},
    'C015': {'income': 200000, 'employment': 'business',       'risk': 'low'},
    'C016': {'income': 47000,  'employment': 'salaried',       'risk': 'medium'},
    'C017': {'income': 25000,  'employment': 'self_employed',  'risk': 'high'},
    'C018': {'income': 88000,  'employment': 'salaried',       'risk': 'low'},
    'C019': {'income': 33000,  'employment': 'unemployed',     'risk': 'very_high'},
    'C020': {'income': 72000,  'employment': 'business',       'risk': 'medium'},
}

CUSTOMER_IDS = list(CUSTOMER_PROFILES.keys())
KAFKA_BOOTSTRAP = 'kafka:29092'

TRANSACTION_CATEGORIES = [
    'groceries', 'fuel', 'utilities', 'entertainment',
    'medical', 'education', 'rent', 'shopping', 'restaurant'
]

# ── Wait for Kafka to be ready ─────────────────────────────────────────
def create_producer(retries=10, delay=8):
    for attempt in range(retries):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda k: k.encode('utf-8')
            )
            log.info("✅ Connected to Kafka!")
            return producer
        except NoBrokersAvailable:
            log.warning(f"⏳ Kafka not ready, retrying ({attempt+1}/{retries})...")
            time.sleep(delay)
    raise Exception("❌ Could not connect to Kafka after retries")


# ── Event generators ───────────────────────────────────────────────────
def generate_transaction(customer_id):
    return {
        "event_type":   "transaction",
        "customer_id":  customer_id,
        "amount":       round(random.uniform(50, 25000), 2),
        "category":     random.choice(TRANSACTION_CATEGORIES),
        "status":       random.choices(
                            ["SUCCESS", "FAILED"],
                            weights=[85, 15]
                        )[0],
        "merchant":     fake.company(),
        "event_time":   datetime.utcnow().isoformat()
    }

def generate_payment_event(customer_id):
    profile = CUSTOMER_PROFILES[customer_id]
    risk = profile['risk']

    # Payment behavior based on customer risk profile
    if risk == 'low':
        status_weights    = [88, 10, 2]
        overdue_choices   = [0, 0, 0, 0, 7]
    elif risk == 'medium':
        status_weights    = [65, 25, 10]
        overdue_choices   = [0, 0, 7, 15, 30]
    elif risk == 'high':
        status_weights    = [45, 35, 20]
        overdue_choices   = [0, 15, 30, 60, 90]
    else:  # very_high
        status_weights    = [25, 35, 40]
        overdue_choices   = [30, 60, 90, 90, 90]

    return {
        "event_type":   "payment",
        "customer_id":  customer_id,
        "payment_type": random.choice(["loan_emi", "credit_card", "utility_bill"]),
        "amount":       round(random.uniform(500, 50000), 2),
        "days_overdue": random.choice(overdue_choices),
        "status":       random.choices(
                            ["ON_TIME", "LATE", "DEFAULTED"],
                            weights=status_weights
                        )[0],
        "event_time":   datetime.utcnow().isoformat()
    }


def generate_profile_event(customer_id):
    profile = CUSTOMER_PROFILES[customer_id]
    risk = profile['risk']

    # Utilization based on risk
    if risk == 'low':
        utilization = round(random.uniform(0.05, 0.30), 2)
        loans       = random.randint(0, 1)
    elif risk == 'medium':
        utilization = round(random.uniform(0.30, 0.60), 2)
        loans       = random.randint(1, 3)
    elif risk == 'high':
        utilization = round(random.uniform(0.55, 0.85), 2)
        loans       = random.randint(2, 4)
    else:
        utilization = round(random.uniform(0.75, 1.0), 2)
        loans       = random.randint(3, 5)

    return {
        "event_type":         "profile",
        "customer_id":        customer_id,
        "monthly_income":     profile['income'] + random.randint(-2000, 2000),
        "employment_type":    profile['employment'],
        "existing_loans":     loans,
        "credit_utilization": utilization,
        "event_time":         datetime.utcnow().isoformat()
    }

# ── Main loop ──────────────────────────────────────────────────────────
def main():
    producer = create_producer()

    log.info("🚀 Starting event stream...")
    event_count = 0

    while True:
        customer_id = random.choice(CUSTOMER_IDS)

        # Pick event type — transactions are most frequent
        roll = random.random()
        if roll < 0.65:
            topic = "transactions"
            event = generate_transaction(customer_id)
        elif roll < 0.88:
            topic = "payment_events"
            event = generate_payment_event(customer_id)
        else:
            topic = "profiles"
            event = generate_profile_event(customer_id)

        producer.send(topic, key=customer_id, value=event)
        event_count += 1

        log.info(f"📤 [{topic}] customer={customer_id} "
                 f"type={event['event_type']} | total sent={event_count}")

        # Flush every 10 events
        if event_count % 10 == 0:
            producer.flush()

        time.sleep(random.uniform(0.5, 2.0))  # realistic pacing


if __name__ == "__main__":
    main()