import json
import random
import time
import uuid
from datetime import datetime, timezone

from faker import Faker
from kafka import KafkaProducer

import os
BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_NAME = "client_tickets"

fake = Faker("fr_FR")

TYPES_DEMANDE = ["Panne technique", "Question facturation", "Demande d'information", "Réclamation", "Résiliation"]
PRIORITES = ["Basse", "Moyenne", "Haute", "Critique"]


def generer_ticket() -> dict:
    return {
        "ticket_id": str(uuid.uuid4()),
        "client_id": random.randint(1000, 1999),
        "created_at": datetime.now(timezone.utc).isoformat(),
        "demande": fake.sentence(nb_words=12),
        "type_demande": random.choice(TYPES_DEMANDE),
        "priorite": random.choice(PRIORITES),
    }

def main():
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: str(k).encode("utf-8"),
    )
    
    print(f"Producteur démarré, envoi vers {BOOTSTRAP_SERVERS} / topic '{TOPIC_NAME}'")
    print("Ctrl+C pour arrêter.\n")

    try:
        while True:
            ticket = generer_ticket()
            producer.send(TOPIC_NAME, key=ticket["client_id"], value=ticket)
            print(f"Envoyé -> {ticket}")

            time.sleep(1)

    except KeyboardInterrupt:
        print("\nArrêt du producteur.")
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
