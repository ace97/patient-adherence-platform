"""
Synthetic Event Generator for Patient Adherence Platform.

Generates three streams of healthcare events and publishes them to Kafka topics
(or Azure Event Hubs via the Kafka-compatible endpoint):

    - pharmacy.refills         : Rx fills/refills with pharmacy + insurance metadata
    - patient.app_events       : Patient mobile-app interactions (logins, reminders, etc.)
    - hcp.engagements          : Healthcare-provider touchpoints (calls, samples, emails)

The generator is designed for both local development (against Dockerized Kafka)
and cloud development (against Azure Event Hubs with SASL/SSL).

Usage
-----
    # Local Kafka (default)
    python generate_events.py --rate 50 --duration 600

    # Azure Event Hubs
    python generate_events.py \\
        --bootstrap-servers <namespace>.servicebus.windows.net:9093 \\
        --security-protocol SASL_SSL \\
        --sasl-mechanism PLAIN \\
        --sasl-username '$ConnectionString' \\
        --sasl-password '<connection-string>' \\
        --rate 50

The event schemas are intentionally close to real-world IQVIA-style data so the
downstream Bronze/Silver/Gold transformations exercise realistic patterns:
late-arriving events, schema evolution, SCD-2 dim updates, and PHI handling.
"""

from __future__ import annotations

import argparse
import json
import logging
import random
import signal
import sys
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Callable

from faker import Faker
from kafka import KafkaProducer
from kafka.errors import KafkaError

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
)
log = logging.getLogger("event-generator")

fake = Faker()
Faker.seed(42)
random.seed(42)


# A small, realistic-ish drug catalog. In production this comes from a reference
# table loaded by ADF, but for the generator we keep it inline for simplicity.
DRUG_CATALOG: list[dict[str, Any]] = [
    {"ndc": "0078-0357-15", "name": "Entresto",     "therapy_area": "Cardiology",   "days_supply": 30},
    {"ndc": "0006-0277-54", "name": "Januvia",      "therapy_area": "Diabetes",     "days_supply": 30},
    {"ndc": "0173-0712-13", "name": "Trelegy",      "therapy_area": "Respiratory",  "days_supply": 30},
    {"ndc": "0069-0157-30", "name": "Eliquis",      "therapy_area": "Cardiology",   "days_supply": 30},
    {"ndc": "0186-5050-28", "name": "Brilinta",     "therapy_area": "Cardiology",   "days_supply": 30},
    {"ndc": "0024-5851-30", "name": "Farxiga",      "therapy_area": "Diabetes",     "days_supply": 30},
    {"ndc": "0074-0124-30", "name": "Humira",       "therapy_area": "Immunology",   "days_supply": 28},
    {"ndc": "0173-0858-13", "name": "Tagrisso",     "therapy_area": "Oncology",     "days_supply": 30},
]

PHARMACY_CHAINS = ["CVS", "Walgreens", "Rite Aid", "Walmart Pharmacy", "Kroger", "Costco"]
INSURANCE_PLANS = ["Commercial", "Medicare Part D", "Medicaid", "Cash", "VA"]
APP_EVENT_TYPES = ["login", "reminder_set", "reminder_dismissed", "dose_logged", "missed_dose", "education_view"]
HCP_INTERACTION_TYPES = ["call_in_person", "call_virtual", "sample_drop", "email_open", "email_click", "speaker_program"]

# Topic names align with what the Bronze notebooks subscribe to.
TOPIC_REFILLS = "pharmacy.refills"
TOPIC_APP_EVENTS = "patient.app_events"
TOPIC_HCP_EVENTS = "hcp.engagements"


# ---------------------------------------------------------------------------
# Stable populations (so events are correlated across streams)
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class Patient:
    patient_id: str
    age: int
    gender: str
    state: str
    plan_type: str
    primary_drug_ndc: str


@dataclass(frozen=True)
class HCP:
    hcp_id: str
    npi: str
    specialty: str
    state: str


@dataclass
class Population:
    """A stable cohort the generator draws from. Generated once at startup."""
    patients: list[Patient] = field(default_factory=list)
    hcps: list[HCP] = field(default_factory=list)

    @classmethod
    def build(cls, n_patients: int = 5_000, n_hcps: int = 500) -> "Population":
        log.info("Building population: %d patients, %d HCPs", n_patients, n_hcps)
        patients = [
            Patient(
                patient_id=f"PAT-{uuid.uuid4().hex[:10].upper()}",
                age=random.randint(35, 85),
                gender=random.choice(["M", "F"]),
                state=fake.state_abbr(),
                plan_type=random.choice(INSURANCE_PLANS),
                primary_drug_ndc=random.choice(DRUG_CATALOG)["ndc"],
            )
            for _ in range(n_patients)
        ]
        hcps = [
            HCP(
                hcp_id=f"HCP-{uuid.uuid4().hex[:8].upper()}",
                npi=str(random.randint(1_000_000_000, 1_999_999_999)),
                specialty=random.choice(["Cardiology", "Endocrinology", "Internal Medicine", "Oncology", "Pulmonology"]),
                state=fake.state_abbr(),
            )
            for _ in range(n_hcps)
        ]
        return cls(patients=patients, hcps=hcps)


# ---------------------------------------------------------------------------
# Event factories
# ---------------------------------------------------------------------------

def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _maybe_late(event_ts: datetime, late_pct: float = 0.05, max_minutes_late: int = 30) -> datetime:
    """Inject some late-arriving events so the Silver layer exercises watermarking."""
    if random.random() < late_pct:
        return event_ts - timedelta(minutes=random.randint(1, max_minutes_late))
    return event_ts


def make_refill_event(pop: Population) -> dict[str, Any]:
    patient = random.choice(pop.patients)
    drug = next(d for d in DRUG_CATALOG if d["ndc"] == patient.primary_drug_ndc)
    event_ts = _maybe_late(datetime.now(timezone.utc))

    # Adherence simulation: ~75% of refills are on-time, the rest have a gap.
    days_since_last_fill = drug["days_supply"] + random.choices(
        [random.randint(-2, 2), random.randint(3, 30)],
        weights=[0.75, 0.25],
    )[0]

    return {
        "event_id": str(uuid.uuid4()),
        "event_ts": event_ts.isoformat(),
        "ingest_ts": _now_iso(),
        "patient_id": patient.patient_id,
        "ndc": drug["ndc"],
        "drug_name": drug["name"],
        "therapy_area": drug["therapy_area"],
        "days_supply": drug["days_supply"],
        "days_since_last_fill": days_since_last_fill,
        "pharmacy_chain": random.choice(PHARMACY_CHAINS),
        "pharmacy_zip": fake.zipcode(),
        "insurance_plan": patient.plan_type,
        "copay_usd": round(random.uniform(0, 250), 2),
        "is_new_rx": random.random() < 0.05,
        "schema_version": "1.0",
    }


def make_app_event(pop: Population) -> dict[str, Any]:
    patient = random.choice(pop.patients)
    event_type = random.choices(
        APP_EVENT_TYPES,
        weights=[0.30, 0.15, 0.10, 0.25, 0.10, 0.10],
    )[0]
    event_ts = _maybe_late(datetime.now(timezone.utc))

    return {
        "event_id": str(uuid.uuid4()),
        "event_ts": event_ts.isoformat(),
        "ingest_ts": _now_iso(),
        "patient_id": patient.patient_id,
        "event_type": event_type,
        "device_os": random.choice(["iOS", "Android"]),
        "app_version": random.choice(["3.14.0", "3.14.1", "3.15.0"]),
        "session_id": str(uuid.uuid4()),
        "metadata": {
            "screen": random.choice(["home", "meds", "education", "profile", "support"]),
            "duration_seconds": random.randint(5, 600) if event_type == "login" else None,
        },
        "schema_version": "1.0",
    }


def make_hcp_event(pop: Population) -> dict[str, Any]:
    hcp = random.choice(pop.hcps)
    event_type = random.choice(HCP_INTERACTION_TYPES)
    event_ts = _maybe_late(datetime.now(timezone.utc))
    drug = random.choice(DRUG_CATALOG)

    return {
        "event_id": str(uuid.uuid4()),
        "event_ts": event_ts.isoformat(),
        "ingest_ts": _now_iso(),
        "hcp_id": hcp.hcp_id,
        "npi": hcp.npi,
        "specialty": hcp.specialty,
        "interaction_type": event_type,
        "ndc_promoted": drug["ndc"],
        "drug_promoted": drug["name"],
        "rep_id": f"REP-{random.randint(1000, 9999)}",
        "duration_minutes": random.randint(2, 45) if "call" in event_type else None,
        "samples_left": random.randint(1, 30) if event_type == "sample_drop" else None,
        "schema_version": "1.0",
    }


# Map of (topic, factory, key_field) so the loop is data-driven.
EVENT_FACTORIES: list[tuple[str, Callable[[Population], dict[str, Any]], str, float]] = [
    (TOPIC_REFILLS,    make_refill_event, "patient_id", 0.50),
    (TOPIC_APP_EVENTS, make_app_event,    "patient_id", 0.35),
    (TOPIC_HCP_EVENTS, make_hcp_event,    "hcp_id",     0.15),
]


# ---------------------------------------------------------------------------
# Kafka publishing
# ---------------------------------------------------------------------------

def build_producer(args: argparse.Namespace) -> KafkaProducer:
    """Build a KafkaProducer that works for both local Kafka and Azure Event Hubs."""
    config: dict[str, Any] = {
        "bootstrap_servers": args.bootstrap_servers,
        "value_serializer": lambda v: json.dumps(v, default=str).encode("utf-8"),
        "key_serializer": lambda k: k.encode("utf-8") if k else None,
        "acks": "all",
        "retries": 5,
        "linger_ms": 50,
        "compression_type": "gzip",
        "client_id": f"adherence-generator-{uuid.uuid4().hex[:6]}",
    }
    if args.security_protocol:
        config["security_protocol"] = args.security_protocol
    if args.sasl_mechanism:
        config["sasl_mechanism"] = args.sasl_mechanism
        config["sasl_plain_username"] = args.sasl_username
        config["sasl_plain_password"] = args.sasl_password

    log.info("Connecting Kafka producer to %s", args.bootstrap_servers)
    return KafkaProducer(**config)


def publish(producer: KafkaProducer, topic: str, key: str, value: dict[str, Any]) -> None:
    future = producer.send(topic, key=key, value=value)
    future.add_errback(lambda exc: log.error("Publish failed for %s: %s", topic, exc))


# ---------------------------------------------------------------------------
# Main loop
# ---------------------------------------------------------------------------

class GracefulExit:
    """Cleanly shut down on SIGTERM / SIGINT so Kafka has a chance to flush."""

    def __init__(self) -> None:
        self.should_exit = False
        signal.signal(signal.SIGINT, self._handle)
        signal.signal(signal.SIGTERM, self._handle)

    def _handle(self, signum: int, _frame: Any) -> None:
        log.info("Received signal %d, shutting down gracefully", signum)
        self.should_exit = True


def run(args: argparse.Namespace) -> None:
    pop = Population.build(n_patients=args.n_patients, n_hcps=args.n_hcps)
    producer = build_producer(args)
    exit_flag = GracefulExit()

    interval = 1.0 / args.rate if args.rate > 0 else 0.0
    deadline = time.monotonic() + args.duration if args.duration else None
    counts: dict[str, int] = {topic: 0 for topic, _, _, _ in EVENT_FACTORIES}
    started = time.monotonic()
    last_log = started

    log.info(
        "Generating events at ~%d/sec for %s seconds. Topics: %s",
        args.rate,
        args.duration if args.duration else "unlimited",
        [t for t, _, _, _ in EVENT_FACTORIES],
    )

    try:
        while not exit_flag.should_exit:
            if deadline and time.monotonic() >= deadline:
                log.info("Duration reached, stopping")
                break

            topic, factory, key_field, _weight = random.choices(
                EVENT_FACTORIES,
                weights=[w for _, _, _, w in EVENT_FACTORIES],
            )[0]
            event = factory(pop)
            publish(producer, topic, key=event[key_field], value=event)
            counts[topic] += 1

            if time.monotonic() - last_log > 5:
                elapsed = time.monotonic() - started
                total = sum(counts.values())
                log.info(
                    "Published %d events (%.1f/sec) | breakdown=%s",
                    total, total / elapsed, counts,
                )
                last_log = time.monotonic()

            if interval:
                time.sleep(interval)

    except KafkaError as exc:
        log.exception("Kafka error: %s", exc)
        sys.exit(1)
    finally:
        log.info("Flushing producer")
        producer.flush(timeout=10)
        producer.close(timeout=10)
        log.info("Final counts: %s", counts)


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Synthetic patient-adherence event generator")
    p.add_argument("--bootstrap-servers", default="localhost:9092",
                   help="Kafka bootstrap servers (default: localhost:9092)")
    p.add_argument("--security-protocol", default=None,
                   choices=[None, "PLAINTEXT", "SASL_PLAINTEXT", "SASL_SSL", "SSL"],
                   help="Security protocol (use SASL_SSL for Azure Event Hubs)")
    p.add_argument("--sasl-mechanism", default=None,
                   help="SASL mechanism (e.g. PLAIN for Event Hubs)")
    p.add_argument("--sasl-username", default=None,
                   help="SASL username (use '$ConnectionString' for Event Hubs)")
    p.add_argument("--sasl-password", default=None,
                   help="SASL password (Event Hubs connection string)")
    p.add_argument("--rate", type=int, default=50, help="Events per second (default: 50)")
    p.add_argument("--duration", type=int, default=0,
                   help="Run duration in seconds. 0 = run forever (default: 0)")
    p.add_argument("--n-patients", type=int, default=5_000, help="Size of synthetic patient pool")
    p.add_argument("--n-hcps", type=int, default=500, help="Size of synthetic HCP pool")
    return p.parse_args()


if __name__ == "__main__":
    run(parse_args())
