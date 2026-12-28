#!/usr/bin/env bash
# Create the topics used by the lab. Safe to run several times.
#
# Run it inside the Kafka container, from the kafka/ folder:
#   docker compose exec kafka bash /scripts/create_topics.sh
set -euo pipefail

KAFKA_TOPICS="/opt/kafka/bin/kafka-topics.sh"
BOOTSTRAP_SERVER="localhost:29092"

# events         : raw input, exactly as found in the dataset
# events_valid   : events that passed validation
# events_invalid : rejected events, with the rejection reason
# counts_*       : number of events per device, one topic per window type
for topic in events events_valid events_invalid \
  counts_tumbling counts_sliding counts_session; do
  # A single partition keeps the events in the same order as the file.
  "$KAFKA_TOPICS" --bootstrap-server "$BOOTSTRAP_SERVER" \
    --create --if-not-exists \
    --topic "$topic" --partitions 1 --replication-factor 1
done

"$KAFKA_TOPICS" --bootstrap-server "$BOOTSTRAP_SERVER" --list
