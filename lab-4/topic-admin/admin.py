import os
import time
import yaml
from confluent_kafka.admin import AdminClient, NewTopic, NewPartitions, ConfigResource, ResourceType

with open("/config/topic.yaml", encoding="utf-8") as file:
    cfg = yaml.safe_load(file)
name = cfg["topic"]
partitions = int(cfg["partitions"])
replication = int(cfg["replication_factor"])
retention_ms = str(cfg["retention_ms"])
segment_ms = str(cfg.get("segment_ms", 604800000))
admin = AdminClient({"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")})

for attempt in range(30):
    try:
        metadata = admin.list_topics(timeout=5)
        break
    except Exception:
        time.sleep(2)
else:
    raise SystemExit("Kafka did not become available")

if name not in metadata.topics:
    result = admin.create_topics([NewTopic(name, num_partitions=partitions, replication_factor=replication, config={"retention.ms": retention_ms, "segment.ms": segment_ms})])
    result[name].result()
    print(f"Created topic {name} with {partitions} partition(s)")
else:
    current = len(metadata.topics[name].partitions)
    if partitions > current:
        admin.create_partitions([NewPartitions(name, partitions)])[name].result()
        print(f"Increased partitions for {name}: {current} -> {partitions}")
    elif partitions < current:
        print(f"Cannot decrease partitions for {name}: current={current}, requested={partitions}")
    else:
        print(f"Topic {name} already has {current} partition(s)")
    resource = ConfigResource(ResourceType.TOPIC, name, set_config={"retention.ms": retention_ms, "segment.ms": segment_ms})
    admin.alter_configs([resource])[resource].result()
    print(f"Set retention.ms={retention_ms}, segment.ms={segment_ms}")
