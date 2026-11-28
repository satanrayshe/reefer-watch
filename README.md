# Reefer Watch

A live cold-chain guard for a small refrigerated-truck fleet. While a truck is still moving, the dispatcher sees how much of each load's temperature budget is left, whether the load will arrive inside that budget, and what to do if it will not.

Built for Configure 2026 (Condense x Bosch Mobility Platforms & Solutions), 28-29 November 2026.

> **Simulated data.** Every truck, GPS point, sensor reading, depot, customer and cold store in this project is synthetic. No real vehicle, person or site is involved. See [What is simulated](#what-is-simulated).

## The problem

A dispatcher at a 10 to 30 truck reefer fleet carries vaccines, dairy and frozen food on long highway runs. Today the temperature log is read after delivery, when the loss has already happened.

A chilled load can only spend a limited time outside its range. A door left open at a roadside stop, or a compressor that quits in afternoon heat, uses that allowance up in minutes. Acting during the trip (close the door, divert to a cold store) saves the load. A report after the trip only records the loss. That is why this has to be a streaming problem.

## What the dispatcher sees

- **Map**: each truck, coloured by status, with depots, customer drops and cold stores.
- **Shipment cards**: product class and range, cabin temperature and trend, budget left, ETA, projected time until the budget runs out, and a plain "arrives inside budget: yes / no".
- **Alert feed**: each alert carries a recommended action, for example "Call the driver and have the door closed now" or "Divert now. Nearest cold store: ...".
- **Pipeline panel**: live message rates for every pipeline stage and topic.

## Architecture

```mermaid
flowchart LR
  G["reeferwatchgen<br/>custom input connector<br/>(synthetic fleet)"] --> RAW[(rw.raw)]
  RAW --> S{{"Split utility<br/>on msg_type"}}
  S --> GPS[(rw.gps)]
  S --> REF[(rw.reefer)]
  S --> CAN[(rw.can)]
  GPS --> GF{{"Geofence transform"}} --> ZON[(rw.gps.zoned)]
  REF --> A1{{"Alert utility<br/>over limit 300 s"}} --> AT[(rw.alerts.temp)]
  REF --> A2{{"Alert utility<br/>door open 120 s"}} --> AD[(rw.alerts.door)]
  REF --> M{{"Merge utility<br/>on truck_id"}}
  ZON --> M --> FUS[(rw.fused)]
  FUS --> B["reeferbrain<br/>custom transform"] --> DEC[(rw.decisions)]
  DEC --> D["Dashboard<br/>(map, cards, alerts, pipeline panel)"]
  AT --> D
  AD --> D
```

Every topic name is prefixed with the team prefix at run time (`<prefix>.rw.raw` and so on), as are the consumer groups.

### Condense stages

| Stage | Condense component | Job |
|---|---|---|
| Ingest | Custom input connector `reeferwatchgen` (this repo, `ROLE=generator`) | Publishes `gps`, `reefer` and `can` messages for six trucks to `rw.raw` |
| Route | Split utility, first match on `msg_type` | Fans `rw.raw` out to `rw.gps`, `rw.reefer`, `rw.can` |
| Place | Geofence transform | Tags each GPS message with the depot, customer or cold-store zone it is inside |
| Detect | Alert utility, twice, grouped by `truck_id` | Cabin over its limit for 300 s; door open for 120 s |
| Fuse | Merge utility on `truck_id` | Joins each reefer reading with the truck's latest zoned position |
| Decide | Custom transform `reeferbrain` (this repo, `ROLE=transform`) | Budget, fault signatures, ETA against budget, recommended action |
| Deliver | Dashboard reads `rw.decisions` and the two alert topics | What the dispatcher sees |

The generator and the decision logic are one container image built from this repository. The `ROLE` environment variable picks which one a deployment runs.

### What the custom transform adds

A plain threshold alert cannot answer "will this load make it?". `reeferbrain` does three things the prebuilt stages do not:

1. **Excursion budget.** Each product class has an allowed range and a budget in minutes. Inside the range nothing is used. Outside it, budget is used at `1 + excess / step` minutes per minute, so a hotter cabin uses it faster.
2. **Projection against ETA.** The temperature slope over the last five minutes is projected forward to give the time until the budget runs out (closed form, in the docstring of [`reeferwatch/brain.py`](reeferwatch/brain.py)). That is compared with the ETA to the destination. If the budget ends first, the load is at risk and the nearest cold store is named.
3. **Signatures that need more than one sensor.**
   - *Compressor fault*: cabin warming above its thermostat band while compressor current is low and the door is closed.
   - *Slow drift (door seal)*: cabin warming while the compressor runs flat out.
   - *Door open outside a geofence*: the same door event inside a depot is normal loading and raises nothing. The plain Alert utility rule fires in both cases; the fused transform only fires on the roadside one. The demo fleet includes both so the difference is visible.

Every alert carries a `reason` field with the numbers used.

## Run it on a laptop

Needs Python 3.12 or newer. The local mode and the tests use only the standard library.

```bash
python -m reeferwatch local
```

Open http://127.0.0.1:8765. This runs the generator, in-process stand-ins for the Condense stages, the decision logic and the dashboard in one process. The page header says "Local mock" in this mode. The stand-ins (`reeferwatch/stages.py`) exist so the pipeline can be developed and tested without the platform; they are not used when the pipeline runs on Condense.

Other commands:

```bash
python -m unittest discover -s tests -t . -v      # 43 tests, about a second
python -m reeferwatch simulate --minutes 150      # headless replay, prints every alert
python tools/make_samples.py                      # regenerate samples/*.json
```

### Reproduce the demo

The simulation is seeded (`--seed 7` by default), so every run plays the same story. The sample clock starts at 13:30 and by default runs six times faster than real time (`RW_TIME_SCALE`).

| Truck | Load | Scenario | What to expect |
|---|---|---|---|
| RW-01 | Vaccines | Compressor stops in afternoon heat | Fault signature, then "will not arrive inside budget" with a cold store to divert to, later the budget runs out |
| RW-02 | Dairy | Door left open at a roadside stop | Door alert after two minutes, a short excursion, recovery once the door is closed |
| RW-03 | Frozen | Leaking door seal | Slow-drift alert, then an at-risk warning well before the limit is crossed |
| RW-04 | Vaccines | Loads at the depot with the door open | No alert from the transform (inside a geofence); the plain door rule does fire |
| RW-05, RW-06 | Dairy, frozen | Normal trips | No alerts |

## Run it on Condense

1. In Condense, create two Applications from this repository (Dockerfile at the root): `reeferwatchgen`, published as a custom **input connector**, and `reeferbrain`, published as a custom **transform**.
2. Deploy `reeferwatchgen` with `ROLE=generator`, then add the Split, Geofence, Alert and Merge stages on the topics in the table above. Sample messages for each topic are in [`samples/`](samples) for stages that need a schema before data is flowing.
3. Deploy `reeferbrain` with `ROLE=transform` on `rw.fused`.
4. Run the dashboard against the same topics:

```bash
pip install -r requirements.txt
RW_ENV_FILE=/path/outside/the/repo/condense.env python -m reeferwatch dashboard
```

### Configuration

All settings are environment variables. Connection details can also be put in a `KEY=VALUE` file named by `RW_ENV_FILE`; [`condense.env.example`](condense.env.example) lists the keys. Keep the filled-in file outside the repository. Values are redacted from logs and tracebacks.

| Variable | Used by | Meaning | Default |
|---|---|---|---|
| `ROLE` | all | `generator`, `transform`, `dashboard`, `local` or `simulate` | `local` (`transform` in the image) |
| `RW_PREFIX` | all | Team prefix for topics and consumer groups | none |
| `RW_KAFKA_BOOTSTRAP` | Kafka roles | Bootstrap servers | none |
| `RW_KAFKA_USERNAME`, `RW_KAFKA_PASSWORD` | Kafka roles | SASL credentials | none |
| `RW_KAFKA_SECURITY_PROTOCOL` | Kafka roles | `SASL_SSL`, `SASL_PLAINTEXT`, `SSL` or `PLAINTEXT` | `SASL_SSL` if a username is set |
| `RW_KAFKA_SASL_MECHANISM` | Kafka roles | SASL mechanism | `SCRAM-SHA-512` |
| `RW_KAFKA_CA_FILE` | Kafka roles | CA certificate file | system store |
| `RW_KAFKA_GROUP` | transform, dashboard | Consumer group | `<prefix>.rw.brain`, `<prefix>.rw.dashboard` |
| `RW_INPUT_TOPICS` | transform | Comma-separated input topics | `<prefix>.rw.fused` |
| `RW_OUTPUT_TOPIC` | generator, transform | Output topic | `<prefix>.rw.raw`, `<prefix>.rw.decisions` |
| `RW_TOPIC_<NAME>` | all | Override one topic name, e.g. `RW_TOPIC_GPS_ZONED` | prefix plus short name |
| `RW_TICK_S`, `RW_TIME_SCALE`, `RW_SEED` | generator | Seconds between ticks, sample-clock speed-up, seed | `1`, `6`, `7` |
| `RW_GEN_FANOUT` | generator | `1` writes `rw.gps`, `rw.reefer`, `rw.can` directly (no Split stage) | off |
| `RW_HTTP_INGEST_URL`, `RW_HTTP_INGEST_HEADER` | generator | POST to an HTTP input connector instead of producing to Kafka | off |
| `RW_ZONE_FIELD` | transform | Field the geofence stage writes the zone name to | `zone` |
| `RW_FIELD_ALIASES_JSON` | transform | JSON map of incoming field names to the names used here, e.g. `{"lat_b": "lat"}` | none |
| `RW_DOOR_OPEN_S`, `RW_FAULT_S`, `RW_SEAL_S`, `RW_RISK_S`, `RW_FAULT_SLOPE`, `RW_SEAL_SLOPE`, `RW_BAND_C`, ... | transform | Decision thresholds (see `BrainConfig`) | see code |
| `RW_PRODUCTS_JSON`, `RW_ZONES_JSON`, `RW_TRUCKS_JSON` | generator, transform | Replace the product, zone or truck tables | tables in `fleet.py` |
| `RW_DASH_HOST`, `RW_DASH_PORT` | dashboard | Bind address and port | `127.0.0.1`, `8765` |
| `RW_DASH_SOURCE` | dashboard | `kafka`, or `http` to receive `POST /ingest/<topic>` from an HTTP output connector (`RW_INGEST_TOKEN` sets a required `X-RW-Token` header) | `kafka` |

Thresholds, product classes and zones are settings, not code, so they can be tuned on a deployed transform without rebuilding the image.

The transform accepts fused messages and also plain `reefer` and `gps` messages. If a message has no zone tag it does the geofencing itself from the zone table, so it keeps working if a prebuilt stage is removed (set `RW_INPUT_TOPICS=<prefix>.rw.reefer,<prefix>.rw.gps`).

## Repository layout

```
reeferwatch/
  generator.py   synthetic fleet: movement, reefer thermal model, scripted scenarios
  fleet.py       sample trucks, routes, zones and product classes
  brain.py       decision logic (the custom transform); pure, no I/O
  stages.py      local stand-ins for Split, Geofence, Alert and Merge
  pipeline.py    stage list and local wiring
  bus.py         in-memory bus, Kafka client with reconnects, HTTP sink
  config.py      settings, secret loading, log redaction
  dashboard.py   state store and HTTP server (server-sent events)
  web/           dashboard page
tests/           unit tests and a seeded end-to-end replay
samples/         one sample message per topic
tools/           sample generator
Dockerfile       one image for the generator, the transform and the dashboard
wheels/          the kafka-python wheel, so the image builds without reaching PyPI
```

## What is simulated

- **All input data.** The fleet, GPS tracks, cabin temperatures, door switch, compressor current, ambient temperature and CAN-like values come from `reeferwatch/generator.py`. Every message carries `"source": "simulated"`.
- **All places.** Depots, customer drops and cold stores are invented and named "Sample ...". Route points are rough hand-placed points along real highway corridors.
- **Time.** The sample clock runs faster than real time by default so a multi-hour trip fits in a demo. The dashboard shows the factor.
- **Thresholds.** Product ranges and budgets are illustrative.

## Limits

- Budget numbers are illustrative. Real ones come from the shipper's stability data for each product.
- Distances are straight-line with a fixed road factor of 1.3; ETA uses the truck's recent average speed. There is no routing engine and no traffic.
- "Nearest cold store" is nearest by straight-line distance, and ignores capacity and opening hours.
- The transform keeps per-shipment state in memory. A restart resets budgets for shipments in progress.
- The projection assumes the current warming trend continues. It is a warning aid, not a guarantee.
- Fault signatures are rules on three signals, tuned on simulated data. They have not been validated against real reefer units.
- The dashboard has no login and binds to localhost by default.

## Third-party components

| Component | Use | Licence |
|---|---|---|
| [kafka-python](https://github.com/dpkp/kafka-python) | Kafka client | Apache-2.0 |
| [Leaflet](https://leafletjs.com) 1.9.4 (loaded from unpkg) | Map | BSD-2-Clause |
| OpenStreetMap tiles and data | Map background | ODbL, attribution shown on the map |

No code, data or models from earlier projects are reused. All code in this repository was written during the build window.

## Licence

MIT. See [LICENSE](LICENSE).
