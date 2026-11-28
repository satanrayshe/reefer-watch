# Reefer Watch

A live cold-chain guard for a small refrigerated-truck fleet. While a truck is still moving, the dispatcher sees how much of each load's temperature budget is left, whether the load will arrive inside that budget, and what to do if it will not.

Built for Configure 2026 (Condense x Bosch Mobility Platforms & Solutions), 28-29 November 2026. Area: Logistics and Last-Mile Optimization.

> **Simulated data.** Every truck, GPS point, sensor reading, depot, customer and cold store in this project is synthetic. No real vehicle, person or site is involved. See [What is simulated](#what-is-simulated).

![The dashboard reading the Condense topics](docs/dashboard.jpg)

## The problem

A dispatcher at a 10 to 30 truck reefer fleet carries vaccines, dairy and frozen food on long highway runs. Today the temperature log is read after delivery, when the loss has already happened.

A chilled load can only spend a limited time outside its range. A door left open at a roadside stop, or a compressor that quits on the highway, uses that allowance up in minutes. Acting during the trip (close the door, divert to a cold store) saves the load. A report after the trip only records the loss. That is why this has to be a streaming problem.

## What runs where

```mermaid
flowchart LR
  subgraph Condense["Condense workspace"]
    G["reeferwatchgen<br/>custom Input Connector<br/>ROLE=generator"]
    B["reeferbrain<br/>custom Transform<br/>ROLE=transform"]
  end
  G -->|"gps, reefer, can"| RAW[("Kafka topic<br/>mnc_rw_raw")]
  RAW --> B
  B -->|"shipment_state, alert"| DEC[("Kafka topic<br/>mnc_rw_decisions")]
  DEC --> D["Dashboard on a laptop<br/>map, shipment cards, alerts"]
  RAW -.->|"rate only"| D
```

| Step | Where it runs | What it does |
|---|---|---|
| Ingest | Condense, custom Input Connector `reeferwatchgen` | Publishes `gps`, `reefer` and `can` messages for six simulated trucks to `mnc_rw_raw`, once a second |
| Geofence, fuse, decide | Condense, custom Transform `reeferbrain` | Reads `mnc_rw_raw`, places each truck against the depot, customer and cold-store zones, joins position with reefer readings per truck, and writes one `shipment_state` per reading plus `alert` messages to `mnc_rw_decisions` |
| Show | Laptop, `python -m reeferwatch dashboard` | Reads `mnc_rw_decisions` (and `mnc_rw_raw` for its message rate) from the same Kafka cluster and serves the page |

Both Condense components are the same container image built from this repository. The `ROLE` environment variable picks which one a deployment runs. `mnc_` is our team's topic prefix on the shared cluster; set `RW_PREFIX` to yours.

The pipeline on the Condense canvas, both components running:

![Condense pipeline canvas](docs/condense-pipeline.png)

Condense's service and topology view of the same pipeline, and the transform's live log in the console:

![Pipeline services and topology](docs/condense-topology.png)

![Live log of the custom transform in Condense](docs/condense-transform-logs.png)

## What the custom transform decides

A plain threshold alert cannot answer "will this load make it?". `reeferbrain` does three things:

1. **Excursion budget.** Each product class has an allowed range and a budget in minutes. Inside the range nothing is used. Outside it, budget is used at `1 + excess / step` minutes per minute, so a hotter cabin uses it faster.
2. **Projection against ETA.** The temperature slope over the last five minutes is projected forward to give the time until the budget runs out (closed form, in the docstring of [`reeferwatch/brain.py`](reeferwatch/brain.py)). That is compared with the ETA to the destination. If the budget ends first, the load is at risk and the nearest cold store is named.
3. **Signatures that need more than one signal.**
   - *Compressor fault*: cabin warming above its thermostat band while compressor current is low and the door is closed. This fires before the cabin has crossed its limit.
   - *Slow drift (door seal)*: cabin warming while the compressor runs flat out.
   - *Door open outside a geofence*: the same door event inside a depot is normal loading and raises nothing. The demo fleet includes both cases.

Every alert carries a recommended action and a `reason` field with the numbers used. Example from `mnc_rw_decisions` (shortened):

```json
{"msg_type": "alert", "truck_id": "RW-01", "shipment_id": "SHP-1004", "kind": "budget_at_risk",
 "severity": "critical", "title": "Will not arrive inside budget",
 "message": "Budget runs out in 61 min but ETA is 205 min.",
 "action": "Divert now. Nearest cold store: ...", "data_source": "simulated"}
```

Sample messages for every topic are in [`samples/`](samples).

## What the dispatcher sees

- **Map**: each truck, coloured by status, with depots, customer drops and cold stores.
- **Shipment cards**: product class and range, cabin temperature and trend, budget left, ETA, projected time until the budget runs out, and a plain "arrives inside budget: yes / no".
- **Alert feed**: each alert with its recommended action.
- **Pipeline panel**: live message rates for the topics the dashboard is reading. The page header names the source: "Condense pipeline (reading the team's Kafka topics)" or "Local mock".

## Reproduce it on Condense

This is what was done for the running pipeline (Condense sandbox, Core v3.0.0). You need a workspace, the Kafka credentials for your team, and two topics created in the Kafka portal: `<prefix>rw_raw` and `<prefix>rw_decisions`.

1. **Create the Application.** Applications > Create Application, language Python, name `reeferwatchgen`. It opens a code editor in the browser.
2. **Upload the code.** Put `Dockerfile`, `requirements.txt`, the `reeferwatch/` folder and the `wheels/` folder at the top level of the editor's workspace. (We uploaded the files rather than linking the Git repository.)
3. **Define the ENVs.** The ENV panel takes a JSON list, one object per variable. For the generator:

   ```json
   [
     {"env_name": "ROLE", "variable_type": "String", "mandatory": true, "default_value": "generator", "about_variable": "Which part of Reefer Watch this app runs"},
     {"env_name": "RW_PREFIX", "variable_type": "String", "mandatory": true, "default_value": "<your prefix>", "about_variable": "Team topic prefix"},
     {"env_name": "RW_KAFKA_BOOTSTRAP", "variable_type": "String", "mandatory": true, "default_value": "<host:port>", "about_variable": "Kafka bootstrap address"},
     {"env_name": "RW_KAFKA_USERNAME", "variable_type": "String", "mandatory": true, "default_value": "<username>", "about_variable": "Kafka SASL username"},
     {"env_name": "RW_KAFKA_PASSWORD", "variable_type": "Password", "mandatory": true, "default_value": "<password>", "about_variable": "Kafka SASL password"},
     {"env_name": "RW_KAFKA_SECURITY_PROTOCOL", "variable_type": "String", "mandatory": true, "default_value": "SASL_PLAINTEXT", "about_variable": "Kafka security protocol"},
     {"env_name": "RW_KAFKA_SASL_MECHANISM", "variable_type": "String", "mandatory": true, "default_value": "SCRAM-SHA-512", "about_variable": "Kafka SASL mechanism"}
   ]
   ```

   A deployed custom application is not handed the cluster's Kafka settings, so they are passed as ENVs. The password uses the `Password` type and stays masked in the console.
4. **Publish.** Publish the Application as a custom **Input Connector**. Condense builds the Docker image; the build log ends with "Build completed" and "Publish completed".
5. **Deploy.** Applications > `reeferwatchgen` > check the ENV values, give it a title > Deploy Application. It appears on the Pipelines canvas and goes to Running.
6. **Repeat for the transform.** Application `reeferbrain`, same files, published as a custom **Transform**. Same ENV list with `ROLE` = `transform`, plus one more variable: `RW_INPUT_TOPICS` = `<prefix>rw_raw`.
7. **Connect them on the canvas.** Pipelines > edit (pencil) > drag from the connector's right handle to the transform's left handle and label the route with the topic name.
8. **Check.** The transform's Logs tab prints `transform: N messages in, M out` every 500 messages.

| Deploy page, input connector | Deploy page, transform |
|---|---|
| ![Deploy page of reeferwatchgen](docs/condense-deploy-reeferwatchgen.png) | ![Deploy page of reeferbrain](docs/condense-deploy-reeferbrain.png) |

In the screenshots the Kafka address is masked as well as the password.

![Build log of reeferbrain](docs/condense-build-log.png)

![Published applications](docs/condense-applications.png)

### Why there is a `wheels/` folder

The Condense build environment could not reach PyPI, so `pip install kafka-python` failed during the image build. The one dependency ships in the repository as a wheel, and the Dockerfile installs it with `--no-index --find-links=wheels`.

### The dashboard

```bash
pip install -r requirements.txt
# condense.env lives outside the repository; condense.env.example lists the keys
RW_ENV_FILE=/path/to/condense.env RW_DASH_TOPICS=mnc_rw_decisions,mnc_rw_raw python -m reeferwatch dashboard
```

PowerShell:

```powershell
$env:RW_ENV_FILE = "C:\path\to\condense.env"
$env:RW_DASH_TOPICS = "mnc_rw_decisions,mnc_rw_raw"
python -m reeferwatch dashboard
```

Open http://127.0.0.1:8765. The dashboard only reads; it publishes nothing.

## Run it without Condense

Needs Python 3.12 or newer. The local mode and the tests use only the standard library.

```bash
python -m reeferwatch local                       # generator + decision logic + dashboard in one process
python -m reeferwatch simulate --minutes 150      # headless replay, prints every alert
python -m unittest discover -s tests -t . -v      # 45 tests, about a second
python tools/make_samples.py                      # regenerate samples/*.json
```

`local` serves the same page at http://127.0.0.1:8765 with the header reading "Local mock". It is for development and tests. It also runs in-process stand-ins for Split, Geofence, Alert and Merge stages (`reeferwatch/stages.py`), which is the pipeline shape planned before the sandbox limits below were known. None of that is used when the pipeline runs on Condense.

### The demo story

The simulation is seeded (`--seed 7` by default), so every run plays the same story. The sample clock starts at 13:30 and by default runs six times faster than real time (`RW_TIME_SCALE`). Each truck starts a new trip after it delivers, so the events repeat.

| Truck | Load | Scenario | What to expect |
|---|---|---|---|
| RW-01 | Vaccines | Compressor stops on the highway | Fault signature, then "will not arrive inside budget" with a cold store to divert to, later the budget runs out |
| RW-02 | Dairy | Door left open at a roadside stop | Door alert after two minutes, a short excursion, recovery once the door is closed |
| RW-03 | Frozen | Leaking door seal | Slow-drift alert, then an at-risk warning well before the limit is crossed |
| RW-04 | Vaccines | Loads at the depot with the door open | No alert (inside a geofence) |
| RW-05, RW-06 | Dairy, frozen | Normal trips | No alerts |

## Configuration

All settings are environment variables. Connection details can also be put in a `KEY=VALUE` file named by `RW_ENV_FILE`; [`condense.env.example`](condense.env.example) lists the keys. Keep the filled-in file outside the repository. Values are redacted from logs and tracebacks.

| Variable | Used by | Meaning | Default |
|---|---|---|---|
| `ROLE` | all | `generator`, `transform`, `dashboard`, `local` or `simulate` | `local` (`transform` in the image) |
| `RW_PREFIX` | all | Team prefix for topics and consumer groups. A prefix ending in `_` or `-` uses that character throughout (`mnc_` gives `mnc_rw_raw`); otherwise a dot joins the parts | none |
| `RW_KAFKA_BOOTSTRAP` | Kafka roles | Bootstrap servers | none |
| `RW_KAFKA_USERNAME`, `RW_KAFKA_PASSWORD` | Kafka roles | SASL credentials | none |
| `RW_KAFKA_SECURITY_PROTOCOL` | Kafka roles | `SASL_SSL`, `SASL_PLAINTEXT`, `SSL` or `PLAINTEXT` | `SASL_SSL` if a username is set |
| `RW_KAFKA_SASL_MECHANISM` | Kafka roles | SASL mechanism | `SCRAM-SHA-512` |
| `RW_KAFKA_CA_FILE` | Kafka roles | CA certificate file | system store |
| `RW_KAFKA_GROUP` | transform, dashboard | Consumer group | `<prefix>rw_brain`, `<prefix>rw_dashboard` |
| `RW_INPUT_TOPICS` | transform | Comma-separated input topics | `<prefix>rw_fused` (set it to the raw topic, as above) |
| `RW_OUTPUT_TOPIC` | generator, transform | Output topic | `<prefix>rw_raw`, `<prefix>rw_decisions` |
| `RW_DASH_TOPICS` | dashboard | Comma-separated topics to read; the pipeline panel shows only these | every pipeline topic |
| `RW_TOPIC_<NAME>` | all | Override one topic name, e.g. `RW_TOPIC_DECISIONS` | prefix plus short name |
| `RW_TICK_S`, `RW_TIME_SCALE`, `RW_SEED` | generator | Seconds between ticks, sample-clock speed-up, seed | `1`, `6`, `7` |
| `RW_DOOR_OPEN_S`, `RW_FAULT_S`, `RW_SEAL_S`, `RW_RISK_S`, `RW_FAULT_SLOPE`, `RW_SEAL_SLOPE`, `RW_BAND_C`, ... | transform | Decision thresholds (see `BrainConfig`) | see code |
| `RW_PRODUCTS_JSON`, `RW_ZONES_JSON`, `RW_TRUCKS_JSON` | generator, transform | Replace the product, zone or truck tables | tables in `fleet.py` |
| `RW_ZONE_FIELD`, `RW_FIELD_ALIASES_JSON` | transform | Field names when an upstream stage already tags zones or renames fields | `zone`, none |
| `RW_GEN_FANOUT`, `RW_HTTP_INGEST_URL`, `RW_HTTP_INGEST_HEADER` | generator | Write per-type topics, or POST to an HTTP input instead of Kafka | off |
| `RW_DASH_HOST`, `RW_DASH_PORT` | dashboard | Bind address and port | `127.0.0.1`, `8765` |
| `RW_DASH_SOURCE` | dashboard | `kafka`, or `http` to receive `POST /ingest/<topic>` (`RW_INGEST_TOKEN` sets a required `X-RW-Token` header) | `kafka` |

Thresholds, product classes and zones are settings, not code, so they can be changed on a deployed transform without rebuilding the image.

## Repository layout

```
reeferwatch/
  generator.py   synthetic fleet: movement, reefer thermal model, scripted scenarios
  fleet.py       sample trucks, routes, zones and product classes
  brain.py       decision logic (the custom transform); pure, no I/O
  bus.py         Kafka client with reconnects, in-memory bus, HTTP sink
  config.py      settings, secret loading, log redaction
  dashboard.py   state store and HTTP server (server-sent events)
  web/           dashboard page
  stages.py      local stand-ins for prebuilt stages (local mode and tests only)
  pipeline.py    stage list and local wiring
tests/           unit tests and a seeded end-to-end replay
samples/         one sample message per topic
tools/           sample generator
docs/            screenshots used in this README
Dockerfile       one image for the generator, the transform and the dashboard
wheels/          the kafka-python wheel, so the image builds without reaching PyPI
```

## What is simulated

- **All input data.** The fleet, GPS tracks, cabin temperatures, door switch, compressor current, ambient temperature and CAN-like values come from `reeferwatch/generator.py`. Every message carries `"source": "simulated"`, and every decision carries `"data_source": "simulated"`.
- **All places.** Depots, customer drops and cold stores are invented and named "Sample ...". Route points are rough hand-placed points along real highway corridors.
- **Time.** The sample clock runs faster than real time by default so a multi-hour trip fits in a demo. The dashboard shows the factor.
- **Thresholds.** Product ranges and budgets are illustrative.

What is not simulated: the pipeline. The connector and the transform run on Condense, the messages go through the Kafka topics, and the dashboard shows what it reads from them.

## Limits

- **No prebuilt Split, Merge, Alert or Geofence stages.** They were not available in the hackathon sandbox, so the custom transform does the geofencing, the per-truck join and the alerting itself. The pipeline is two custom components and two topics, not a chain of prebuilt stages.
- **The dashboard runs on a laptop,** not on Condense. It is a read-only Kafka consumer.
- **SASL_PLAINTEXT.** The sandbox broker accepts SCRAM-SHA-512 without TLS, so the connection is authenticated but not encrypted. The code defaults to `SASL_SSL`; use that on any cluster that offers it.
- **Kafka settings are passed as ENVs** to both components, because a deployed custom application is not given them by the platform.
- Budget numbers are illustrative. Real ones come from the shipper's stability data for each product.
- Distances are straight-line with a fixed road factor of 1.3; ETA uses the truck's recent average speed. There is no routing engine and no traffic.
- "Nearest cold store" is nearest by straight-line distance, and ignores capacity and opening hours.
- The transform keeps per-shipment state in memory. A restart resets budgets for shipments in progress. It should run as a single replica.
- The projection assumes the current warming trend continues. It is a warning aid, not a guarantee.
- Fault signatures are rules on three signals, tuned on simulated data. They have not been validated against real reefer units.
- The dashboard has no login and binds to localhost by default.

## Third-party components

| Component | Use | Licence |
|---|---|---|
| [kafka-python](https://github.com/dpkp/kafka-python) 2.3.3 (wheel in `wheels/`) | Kafka client | Apache-2.0 |
| [Leaflet](https://leafletjs.com) 1.9.4 (loaded from unpkg) | Map | BSD-2-Clause |
| OpenStreetMap tiles and data | Map background | ODbL, attribution shown on the map |

No code, data or models from earlier projects are reused. All code in this repository was written during the build window.

## Licence

MIT. See [LICENSE](LICENSE).
