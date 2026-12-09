"""SM-01: real Kafka production and consumption in an isolated topic."""
import json
import time

from config import docker_exec, monotonic_s
from . import result, guard

KAFKA = "lakehouse-kafka"
BOOTSTRAP = "localhost:9092"


def produce_and_consume(cases, rid):
    t0 = time.perf_counter_ns()
    topic = f"stage54a.{rid}.events"
    def _run():
        created = docker_exec(KAFKA, "/opt/kafka/bin/kafka-topics.sh",
                              "--bootstrap-server", BOOTSTRAP, "--create",
                              "--topic", topic, "--partitions", "1", "--replication-factor", "1",
                              timeout=60)
        lines = "\n".join(json.dumps(c["payload"], sort_keys=True) for c in cases) + "\n"
        prod = docker_exec(KAFKA, "/opt/kafka/bin/kafka-console-producer.sh",
                           "--bootstrap-server", BOOTSTRAP, "--topic", topic,
                           input_text=lines, timeout=120)
        cons = docker_exec(KAFKA, "/opt/kafka/bin/kafka-console-consumer.sh",
                           "--bootstrap-server", BOOTSTRAP, "--topic", topic,
                           "--from-beginning", "--max-messages", str(len(cases)),
                           "--timeout-ms", "30000", timeout=90)
        consumed = []
        for line in cons["stdout"].splitlines():
            line = line.strip()
            if line.startswith("{"):
                try:
                    consumed.append(json.loads(line))
                except ValueError:
                    pass
        expected = [c["payload"] for c in cases]
        ok = (prod["returncode"] == 0 and cons["returncode"] == 0 and
              consumed == expected and len(consumed) == len(cases))
        return result("SM-01", "passed" if ok else "failed", {
            "topic": topic,
            "service": "kafka",
            "operation": "kafka-topics --create + console-producer + console-consumer --from-beginning",
            "produced_count": len(cases),
            "consumed_count": len(consumed),
            "payloads_match": consumed == expected,
            "producer_returncode": prod["returncode"],
            "consumer_returncode": cons["returncode"],
            "topic_create_returncode": created["returncode"],
            "sample_consumed_payload": consumed[0] if consumed else None,
            "note": "Console consumer output parsed from real Kafka; no local file was used as a substitute.",
        }, error=None if ok else f"producer_rc={prod['returncode']} consumer_rc={cons['returncode']} match={consumed == expected}", t0=t0)
    return guard("SM-01", _run, t0)
