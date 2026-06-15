import json
import random
import ssl
from datetime import datetime, timezone
from pathlib import Path
from kafka import KafkaProducer

BOOTSTRAP   = "rc1a-8g77k910q2ngh6d7.mdb.yandexcloud.net:9091"
TOPIC       = "applications"
USER        = "producer_user"
PASSWORD    = "1234567qQ!"
CA_CERT     = str(Path.home() / ".kafka" / "YandexCA.crt")
MESSAGES    = 80_000

regions   = ["DE-HE", "DE-BY", "DE-BW", "DE-NW", "DE-SN"]
risks     = ["low", "medium", "high"]
decisions = ["approved", "rejected", "manual_review"]
doc_types = ["passport", "income_proof", "id_card"]


def build_ssl_context():
    ctx = ssl.create_default_context(cafile=CA_CERT)
    return ctx


def make_message(i):
    score = random.randint(300, 850)
    risk = "low" if score >= 720 else ("medium" if score >= 580 else "high")
    return {
        "application_id": f"loan_{700000 + i}",
        "customer": {
            "customer_id": f"cust_{random.randint(100, 9999)}",
            "region": random.choice(regions),
        },
        "loan": {
            "amount": random.randint(1000, 50000),
            "term_months": random.choice([12, 24, 36, 48, 60]),
        },
        "scoring": {
            "score": score,
            "risk_level": risk,
        },
        "documents": [
            {"type": random.choice(doc_types),
             "status": random.choice(["verified", "pending", "rejected"])}
        ],
        "decision_status": random.choice(decisions),
        "submitted_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }


def main():
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        security_protocol="SASL_SSL",
        sasl_mechanism="SCRAM-SHA-512",
        sasl_plain_username=USER,
        sasl_plain_password=PASSWORD,
        ssl_context=build_ssl_context(),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
    )
    for i in range(1, MESSAGES + 1):
        producer.send(TOPIC, make_message(i))
        if i % 10000 == 0:
            producer.flush()
            print(f"Отправлено {i} сообщений")
    producer.flush()
    producer.close()
    print("Готово.")


if __name__ == "__main__":
    main()
