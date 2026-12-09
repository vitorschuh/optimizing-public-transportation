# Optimizing Public Transportation

A streaming pipeline for the Chicago Transit Authority (CTA), built for the Udacity Data Streaming Nanodegree. A simulator produces train arrivals, turnstile entries and weather. Kafka moves the data around, Faust and KSQL reshape it, and a small web page shows the result.

![Pipeline](images/authored-diagram.png)

## What you need

- Docker with Compose. The images are `linux/amd64`, so on Apple Silicon they run under emulation and print a platform warning. That is harmless.
- Python 3.13
- These ports free: 2181, 5432, 8081-8088, 9092

Each folder has its own virtualenv:

```bash
cd producers && python3.13 -m venv env && env/bin/pip install -r requirements.txt
cd ../consumers && python3.13 -m venv env && env/bin/pip install -r requirements.txt
```

Then copy `.env.example` to `.env` at the repo root and fill in the Postgres user and password. Both `docker-compose.yaml` and `producers/connector.py` read from it.

## Running it

The order matters: KSQL needs the turnstile topic to exist, and Faust needs the Connect topic.

```bash
docker compose up -d                       # wait until 8081, 8082, 8083 and 8088 respond
cd producers && env/bin/python connector.py
cd producers && env/bin/python simulation.py            # leave it running
cd consumers && env/bin/python ksql.py                  # once the turnstile topic exists
cd consumers && env/bin/faust -A faust_stream worker -l info   # leave it running
cd consumers && env/bin/python server.py                # then open http://localhost:8888
```

Kafka has no volume here, so `docker compose down` throws away every topic, schema and the connector. To start completely fresh, run `docker compose down -v`, delete `consumers/stations-stream-data`, and go through the steps again.

### Topics

| Topic | Written by | Format |
|---|---|---|
| `org.chicago.cta.station.arrivals.<station>` | simulation | Avro |
| `org.chicago.cta.turnstile.entries.v1` | simulation | Avro |
| `org.chicago.cta.weather.v1` | REST Proxy | Avro |
| `org.chicago.cta.connect.stations` | Kafka Connect | JSON with embedded schema |
| `org.chicago.cta.stations.table.v1` | Faust | JSON |
| `TURNSTILE_SUMMARY` | KSQL | JSON |

## Code layout

```
producers/
  config.py             endpoints, topic names and paths (single source of truth)
  factories.py          create_lines(), create_default_schedule()
  connector.py          builds and registers the Kafka Connect connector
  simulation.py         TimeSimulation: the clock that drives lines and weather
  models/
    producer.py         Producer base class (Avro producer + topic setup)
    topic_manager.py    TopicManager: creates topics once, on demand
    schema_loader.py    loads Avro schemas (parsed or plain dict)
    naming.py           slugify() and arrivals_topic_for()
    station.py, turnstile.py, turnstile_hardware.py, train.py, line.py, weather.py
consumers/
  config.py             endpoints and topic names
  consumer.py           KafkaConsumer (async polling, offsets, error handling)
  consumer_factory.py   create_consumer(topic, handler, ConsumerKind)
  faust_stream.py       Connect envelope -> TransformedStation table
  ksql.py               TURNSTILE and TURNSTILE_SUMMARY statements
  server.py             Tornado app: check_prerequisites(), build_consumers()
  models/
    lines.py            picks the line of each message
    line.py             routes a message to the handler of its topic
    station.py, weather.py
```

Each folder is still run from its own directory (`cd producers && python simulation.py`), so imports are relative to it.

## Code refactor notes

A behaviour-preserving cleanup done after the project was finished.

- **Single responsibility.** Topic creation left `Producer` and moved to `TopicManager`. Schema loading, topic naming, connector configuration, line assembly and consumer assembly each have their own function or module. Long methods such as `server.run_server` and `Line.process_message` were split.
- **No more scattered constants.** Hosts, ports and topic names live in one `config.py` per package instead of being repeated as string literals.
- **Dependency inversion.** `Producer` receives its `TopicManager` as a parameter (defaulting to a shared instance), so it can be replaced in tests.
- **Factories.** `create_lines()` builds the lines from the stations CSV, `create_consumer()` hides the Avro versus JSON choice behind a `ConsumerKind`.
- **Message routing.** `consumers/models/line.py` picks a handler per topic (`_select_handler`) instead of a chain of `if` blocks, and `Lines` keeps a color-to-line map instead of repeating branches.
- **Types and docstrings.** Every function, method, class attribute and local variable is annotated, and public functions have PEP 257 docstrings with Args/Returns. `mypy` runs clean on `producers/`.
- **Small fixes found along the way.** The two `Status` enums were renamed because the same name was used for the class attribute and the instance attribute. `datetime.utcnow()` became a timezone-aware `datetime.now(timezone.utc)`. The unused weekday enum and the dead code in `Line._advance_trains` were removed. One oddity was kept on purpose: `TurnstileHardware._riders_for` has an always-true condition (`dow >= 0 or dow < 5`), so every day uses the weekday average, as in the original code.
- **Not changed.** Topic names, message formats, schemas and the way each script is started.

## What changed along the way

**Setup**
- Bumped dependencies so everything runs on Python 3.13: `confluent-kafka` 1.1.0 to 2.16.2, `pandas` 0.24.2 to 3.1.1, `requests` 2.22.0 to 2.34.2, `tornado` 6.0.3 to 6.6.1.
- Moved the KSQL image from `cp-ksql-server:5.2.2` to `cp-ksqldb-server:5.5.0` and dropped the obsolete `version` key from the compose file.
- Took the Postgres credentials out of the code and the compose file and into `.env`.
- Set the transaction log replication factor and min ISR to 1 on `kafka0`. With a single broker, KSQL statements time out without that.

**Step 1: Producers**
- Topics are created only if they are missing (1 partition, 1 replica).
- The turnstile sends one message per entry, because KSQL counts messages, and all stations share one topic.
- The turnstile key is now a unique string instead of a `long` (details in the rubric notes).

**Step 2: Weather through the REST Proxy**
- Posts to `/topics/<topic>` with the Avro v2 content type, sending the key and value schemas as JSON strings so they get registered.

**Step 3: Kafka Connect**
- JDBC source on the `stations` table in `incrementing` mode on `stop_id`, polling every 10 minutes since the table never changes.
- The topic prefix avoids starting with `org.chicago.cta.station`, which `lines.py` uses to recognize arrivals.
- Key and value use `JsonConverter` with the schema embedded in each message.

**Step 4: Faust**
- Replaced `faust==1.7.4`, which does not install on Python 3.13, with `faust-streaming==0.15.5`.
- Reads the Connect envelope (`{"schema": ..., "payload": ...}`) and writes a `TransformedStation` with the line color.

**Step 5: KSQL**
- `TURNSTILE` (Avro) over the turnstile topic, and `TURNSTILE_SUMMARY` (JSON) with the count per `station_id`.

**Step 6: Consumers**
- Avro topics use `AvroConsumer`, the two JSON topics use a plain `Consumer`.
- Everything reads from the beginning of the topic, and the arrivals regex picks up topics created after startup.
- A message that fails to deserialize is logged and skipped instead of stopping the consumer.

## Rubric notes

A few places where the project is open to a different reading of the rubric, and why it ended up the way it is.

1. **Kafka Connect and the Schema Registry.** The rubric asks for JSON on both key and value, and also for the stations key and value schemas to show up in the Schema Registry. `JsonConverter` never writes to the Registry, so both cannot be true at once. The project keeps JSON with the schema embedded in each message, and there are no `stations` subjects in the Registry. On top of that, the JDBC source emits a `null` key, so there would be no key schema to register anyway.
2. **One turnstile topic.** The rubric talks about turnstiles "for each of those stations". KSQL 5.5 builds a table from a single topic, so every station writes to `org.chicago.cta.turnstile.entries.v1`, and each message carries `station_id`, `station_name` and `line`.
3. **String key on the turnstile.** KSQL 5.5 reads Kafka keys as strings. A binary Avro `long` key does not survive that, and many distinct keys collapse into one: the `TURNSTILE` table kept 1,450 distinct keys out of 3,400 messages. A unique ASCII key gives one row per message, and the `TURNSTILE_SUMMARY` total matches the topic. The rubric only checks value schemas, so this does not affect it.
4. **Topic names.** Everything follows `org.chicago.cta.<domain>.<name>.v1`, except the arrivals topics (no version suffix) and `TURNSTILE_SUMMARY`, whose name is fixed by the KSQL and consumer code.
5. **Topics created by hand.** The producer topics and the weather topic are created explicitly. The Connect stations topic is still auto-created by Kafka Connect.
6. **Rows on the status page.** The page lists 94 stations (33 red, 33 blue, 28 green), which matches `cta_stations.csv`. A station served by two lines shows up under each one.
