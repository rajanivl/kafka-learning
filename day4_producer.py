"""
Day 4: Idempotent producer for claim lifecycle events.

Sends Filed -> Assessed -> Approved -> Paid events for each claim, keyed by
claim ID, with a unique event_id on every event. Optionally sends some
broken (non-JSON) messages so the consumer's dead-letter topic has work to do.

Run (Ubuntu, project folder, .venv active):
    python day4_producer.py                 # 20 claims, a bad message every 7th claim
    python day4_producer.py --claims 50 --bad-every 0   # no bad messages
"""

import argparse
import json
import uuid
from datetime import datetime, timedelta, timezone

from confluent_kafka import Producer

TOPIC = "claims.events"
STATUSES = ["Filed", "Assessed", "Approved", "Paid"]

parser = argparse.ArgumentParser()
parser.add_argument("--claims", type=int, default=20, help="number of claims to send")
parser.add_argument("--bad-every", type=int, default=7,
                    help="send one broken message every N claims (0 = never)")
args = parser.parse_args()

producer = Producer({
    "bootstrap.servers": "localhost:9092",
    # Idempotence: the broker de-duplicates retries using a producer ID +
    # sequence numbers. It also forces acks=all (wait for all in-sync replicas).
    "enable.idempotence": True,
    "acks": "all",
    "linger.ms": 5,             # wait up to 5 ms to batch messages together
    "compression.type": "lz4",  # smaller batches on the network
})

sent = {"ok": 0, "failed": 0}


def on_delivery(err, msg):
    if err:
        sent["failed"] += 1
        print(f"  FAILED {msg.key()}: {err}")
    else:
        sent["ok"] += 1


base_time = datetime(2026, 12, 7, 9, 0, tzinfo=timezone.utc)

for i in range(1, args.claims + 1):
    claim_id = f"C-{7000 + i}"
    amount = 1000 + (i * 137) % 40000

    for step, status in enumerate(STATUSES):
        event = {
            "event_id": str(uuid.uuid4()),   # unique per event -> lets consumers de-duplicate
            "claim_id": claim_id,
            "status": status,
            "amount": amount,
            "event_time": (base_time + timedelta(minutes=i, hours=step)).isoformat(),
        }
        producer.produce(TOPIC, key=claim_id, value=json.dumps(event), on_delivery=on_delivery)
        producer.poll(0)

    # A "poison" message: not valid JSON. The consumer should send it to the DLQ.
    if args.bad_every and i % args.bad_every == 0:
        producer.produce(TOPIC, key=claim_id, value="{this is not valid json", on_delivery=on_delivery)

producer.flush()
print(f"Delivered {sent['ok']} messages to '{TOPIC}' ({sent['failed']} failed).")
