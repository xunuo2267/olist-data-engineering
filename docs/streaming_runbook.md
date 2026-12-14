# Kafka/Flink streaming demo (Windows PowerShell)

This extension is separate from the Airflow warehouse and the Spark batch job.
It replays Olist order-item CSV rows as Kafka events. Flink keeps the first
event for each `event_id`, groups those events by order status, and writes the
latest count and **item-price** total to a Kafka upsert topic. This metric does
not include freight or represent the whole order payment.

## Files and data

- `docker-compose.streaming.yml`: Kafka, Flink JobManager, Flink TaskManager,
  and two named Docker volumes. The `kafka_store` volume holds Kafka data;
  `flink_state` holds Flink checkpoint files.
- `streaming/flink.Dockerfile`: Flink 2.2.1 plus the matching Kafka SQL connector
  and a writable state directory.
- `streaming/replay_order_events.py`: reads the two CSVs under `data/real/` and
  prints one JSON message per order-item row. `--limit` caps the replay size.
- `streaming/order_status_metrics.sql`: declares source and sink tables,
  removes duplicate `event_id` values, and runs the continuous aggregation.
- The Olist CSVs under `data/real/` are local inputs and are not committed.
  The original Airflow setup defaults to `data/raw/`; its local real-data run
  used `RAW_DATA_DIR=/opt/airflow/data/real`.

Run commands below from the project root in PowerShell.

## Start the services

Start Docker Desktop first. Build the local Flink image and start the services:

```powershell
docker build -f .\streaming\flink.Dockerfile -t ecommerce-flink:2.2.1-state .
docker compose -f .\docker-compose.streaming.yml up -d kafka jobmanager taskmanager
docker compose -f .\docker-compose.streaming.yml ps
```

`docker build` combines the base Flink image and the Kafka connector into the
image named in Compose. `up -d` starts the three containers in the background.
`ps` should show all three as `Up`. The Flink UI is at
<http://localhost:8081>.

Create the input and output Kafka topics once per new Kafka volume:

```powershell
docker compose -f .\docker-compose.streaming.yml exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --create --if-not-exists --topic order_events --partitions 1 --replication-factor 1
docker compose -f .\docker-compose.streaming.yml exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --create --if-not-exists --topic order-status-metrics --partitions 1 --replication-factor 1 --config cleanup.policy=compact
```

Kafka is reachable as `kafka:19092` from containers and as `localhost:9092`
from Windows. The output topic uses compaction because each `order_status`
key has a latest value. Old values can still appear when a consumer reads
from the beginning; compaction is asynchronous.

## Submit the Flink SQL job

```powershell
docker compose -f .\docker-compose.streaming.yml cp .\streaming\order_status_metrics.sql jobmanager:/tmp/order_status_metrics.sql
docker compose -f .\docker-compose.streaming.yml exec jobmanager /opt/flink/bin/sql-client.sh -f /tmp/order_status_metrics.sql
docker compose -f .\docker-compose.streaming.yml exec jobmanager /opt/flink/bin/flink list
```

The first command copies the SQL file into the JobManager container. The SQL
client creates the Kafka tables and submits a long-running job. `flink list`
should show one job in `RUNNING` state. Save the new Job ID shown by the SQL
client; it changes on each submission. Avoid submitting the same job twice,
because that creates two writers to the same output topic.

## Replay and inspect events

```powershell
python .\streaming\replay_order_events.py --limit 3 | docker compose -f .\docker-compose.streaming.yml exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:19092 --topic order_events
docker compose -f .\docker-compose.streaming.yml exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:19092 --topic order-status-metrics --from-beginning --formatter-property print.key=true --timeout-ms 10000
```

The replay script prints JSON lines. PowerShell pipes them into Kafka's
producer; `exec -T` allows the pipe to be used without an interactive terminal.
The consumer shows the status key and metric value. It may print several
updates for the same key. The final update for a key is its latest aggregate.
With a fresh input topic, these three sample item events produce
`item_rows=3` and `item_price_total=497.80` for `delivered`. Replaying the
same events again should leave the **logical** count at three because Flink
keeps the first row for each `event_id`. Existing messages in `order_events`
change the expected totals. The consumer's timeout message after 10 seconds
without a new message does not mean the Flink job failed.

## Checkpoints and restarts

The SQL file requests a checkpoint every 10 seconds, stores it under
`file:///opt/flink/state/checkpoints`, and retains checkpoints when a job is
canceled. In the Flink UI, open the running job's **Checkpoints** tab and
check `Completed`, `Failed`, and `Path`. A path under
`/opt/flink/state/checkpoints` confirms that checkpoint data is being written
to the named Docker volume. The observed run completed 19 of 19 checkpoints
with zero failures.

We also observed an earlier job recover after restarting the TaskManager:
the UI showed `Restored: 4` and the job returned to `RUNNING`. That test was
before the filesystem volume was added. A full Docker/Desktop shutdown and
restore from the new persistent checkpoint has **not yet been validated**.
Checkpoint files surviving a restart do not automatically restart the Flink
job; automatic cluster recovery needs additional configuration. Do not claim
automatic restart or exactly-once end-to-end recovery from this demo alone.

To stop the services without deleting their named volumes:

```powershell
docker compose -f .\docker-compose.streaming.yml stop
```

On the next day, start Docker Desktop and run the `up -d` command above. Check
`flink list` before submitting SQL again. Running the SQL file again creates
a new job that starts reading the input topic from its earliest offset; it is
**not** a restore of the old job's checkpoint. Kafka input and output history
remain in `kafka_store` unless the volume is deleted.
