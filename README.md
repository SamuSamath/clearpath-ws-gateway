# ClearPath WebSocket Gateway (Condense Output Connector)

Architecture: see [ARCHITECTURE.md](./ARCHITECTURE.md) (service level) and the [system architecture](https://github.com/SamuSamath/ClearPath/blob/main/ARCHITECTURE.md) (dual-plane design, Condense deployment matrix, topic contract).

```mermaid
flowchart LR
  subgraph S1["Stage 1: Input Connector"]
    SIM["clearpath-corridor-simulator<br/>Role: Input Connector<br/>Expose HTTP(s): ON (:8080) • Expose TCP: OFF<br/>Emitters: 1000ms Ambulance • 2000ms 220-Fleet Batch • 5000ms + Instant Clear"]
  end
  subgraph S2["Stage 2: ACL-Prefixed Kafka Topics (no-name_.*)"]
    T1["no-name_.ambulance-telemetry<br/>Key: ambulance_id • 1000ms"]
    T2["no-name_.road-users-state<br/>Key: user_id • 2000ms (145 SEG + 75 CROSS)"]
    T3["no-name_.junction-state<br/>Key: junction_id • 5000ms + Interrupt"]
    T4["no-name_.routed-alerts<br/>Key: recipient_id • Event-Driven"]
  end
  subgraph S3["Stage 3: Custom Transform"]
    RT["clearpath-corridor-router<br/>Role: Custom Transform<br/>Expose HTTP(s): OFF • Expose TCP: OFF<br/>Group: no-name_router-group<br/>Drop 75 CROSS-* -> Haversine and Heading >= 0 -> 1x SMS Set Dedup -> CLEARED Gate"]
  end
  subgraph S4["Stage 4: Output Connector (this repo)"]
    GW["clearpath-ws-gateway<br/>Role: Output Connector<br/>Expose HTTP(s): ON (:8080) • Expose TCP: OFF<br/>Group: no-name_ws-gateway-group<br/>SnapshotCache hydration • 50ms ROAD_USERS_TICK coalescing<br/>SIMULATOR_URL human-command proxy"]
  end
  SIM --> T1 & T2 & T3
  T1 & T2 & T3 --> RT
  RT --> T4
  T1 & T2 & T3 & T4 --> GW
  GW -.->|"Human-triggered commands"| SIM
  classDef connector fill:#e0e7ff,stroke:#4f46e5,stroke-width:2px,color:#0f172a
  classDef transform fill:#fef3c7,stroke:#d97706,stroke-width:2px,color:#0f172a
  classDef kafka fill:#dcfce7,stroke:#16a34a,stroke-width:2px,color:#0f172a
  classDef activeService stroke:#1d4ed8,stroke-width:4px
  class SIM,GW connector
  class RT transform
  class T1,T2,T3,T4 kafka
  class GW activeService
```

Phase 3 of the ClearPath pipeline. This service is a **Condense output connector**: it consumes the simulator's state topics and the router's alerts, keeps a snapshot of the corridor in memory, and serves it to browsers over a WebSocket. It also proxies the control REST calls to the simulator. It runs inside Condense and locally on `PORT=8082`, beside the simulator on `8080` and the router on `8081`.

## Scope and disclaimers

- **Synthetic sandbox data only.** The corridor, vehicles and signals are simulated. The gateway never controls real vehicles or touches live infrastructure. This follows the Configure 2026 rule "Stay in a Sandbox".
- **AI-assisted scaffolding.** The code was drafted with AI assistance (Devin) and reviewed by the team. Behaviour is covered by the unit and HTTP tests in `test/`. A live run against the Condense broker is a separate verification step.
- **License:** MIT. See `LICENSE`.

## Architecture

```
src/
  config/env.js                      validates environment variables (names only in errors)
  state/SnapshotCache.js             in-memory corridor snapshot, alerts, SMS-first record, metrics
  messaging/RoadUserBatcher.js       micro-batches road-user updates into one array per 50 ms window
  messaging/KafkaAlertConsumer.js    consumes four topics and feeds the cache and broadcaster
  ws/WebSocketBroadcaster.js         WebSocket endpoint: INITIAL_SNAPSHOT per client, fan-out to all
  api/GatewayHttpServer.js           GET /health and REST proxy to the simulator
  index.js                           composition root, 2 s stats broadcast, graceful shutdown
```

## Kafka topics (input)

Topic names use the team prefix `<TEAM_PREFIX>.<topic>`. The consumer group is `<TEAM_PREFIX>ws-gateway-group`.

| Topic | Payload | Gateway action |
|---|---|---|
| `ambulance-telemetry` | `AmbulanceTelemetry` | update snapshot; broadcast `TELEMETRY_TICK` |
| `road-users-state` | `RoadUserState` (one per message) | update snapshot; batched into `ROAD_USERS_TICK` |
| `junction-state` | `JunctionState` | update snapshot; broadcast `JUNCTION_UPDATE` |
| `routed-alerts` | `RoutedAlert` | update alerts and SMS record; broadcast `ROUTED_ALERT` |

## WebSocket contract (output)

Every frame is JSON text in the form `{ "type": ..., "data": ... }`.

- **On connect:** `INITIAL_SNAPSHOT` with `data = { ambulance, roadUsers, junctions, alerts, smsAlerts, stats }`. `smsAlerts` is an object keyed by `recipient_id`. This matches `InitialSnapshot` in the frontend types.
- **`TELEMETRY_TICK`:** one ambulance telemetry object per second.
- **`ROAD_USERS_TICK`:** an array of road-user states, flushed every 50 ms.
- **`JUNCTION_UPDATE`:** one junction state.
- **`ROUTED_ALERT`:** one routed alert.
- **`PIPELINE_STATS`:** every 2 s, with exactly six keys: `ingested_events_per_sec, corridor_matched, off_route_dropped, sms_deduplicated, latency_ms, timestamp`. These match `PipelineStats` in the frontend types.

Alert handling: a `CLEARED` alert removes that recipient from `alerts` and leaves `smsAlerts` unchanged. `sms_deduplicated` counts only non-CLEARED alerts with `send_sms_now: false`. `latency_ms` is the gap between the telemetry timestamp and gateway receipt.

## REST proxy

The gateway forwards these calls to `SIMULATOR_URL`, and relays the upstream status and body.

| Method | Path | Forwarded to simulator |
|---|---|---|
| POST | `/api/emergency` | `/api/emergency` |
| POST | `/api/sim/speed` | `/api/sim/speed` (`0` pauses) |
| POST | `/api/sim/reset` | `/api/sim/reset`; clears gateway alerts and metrics only if the upstream answered 2xx |
| POST | `/api/junction/:junctionId/clear` | `/api/junction/:id/clear` |
| POST | `/api/gps/live` | `/api/gps/live` (extra keys pass through) |

If the simulator is unreachable the gateway returns `502 { "error": "simulator unreachable" }`.

`GET /health` returns `{ status, connectedClients, cachedRoadUsers, activeAlerts, simulatorUrl }`.

## Configuration

Copy `.env.example` to `.env` and fill in the Condense values. Never commit `.env`.

| Variable | Required | Default | Notes |
|---|---|---|---|
| `KAFKA_BROKER` | yes | | comma-separated list |
| `KAFKA_SASL_MECHANISM` | no | `scram-sha-256` | `plain`, `scram-sha-256` or `scram-sha-512` (case-insensitive) |
| `KAFKA_SSL` | no | `false` | `false` for SASL_PLAINTEXT |
| `KAFKA_SSL_REJECT_UNAUTHORIZED` | no | `false` | used only when `KAFKA_SSL=true` |
| `KAFKA_USERNAME` | yes | | |
| `KAFKA_PASSWORD` | yes | | |
| `TEAM_PREFIX` | yes | | topic and ACL prefix |
| `PORT` | no | `8080` | set `8082` to run beside the simulator and router |
| `SIMULATOR_URL` | no | `http://localhost:8080` | base URL of the simulator's control API |

## Run

```bash
npm install
npm test          # node --test: config, cache, batcher, consumer, WebSocket, HTTP proxy
npm start         # needs a populated .env with real Condense credentials
```

## Known behaviour to review

- **Cold start:** the consumer starts from the latest offsets, so after a restart the snapshot is empty until the next simulator and router messages arrive (road users every 2 s, junctions every 5 s).
- **Reset on a non-JSON 2xx:** if the simulator answers 2xx with a body that is not JSON, the gateway still clears its alerts and metrics but returns 502.
- **Frontend latency override:** the browser overwrites `stats.latency_ms` with its own measurement on every `TELEMETRY_TICK` (`ClearPath/src/engine/transport.ts`). The gateway's value is therefore informational in the live UI.
- **Shutdown:** after `close()` the WebSocket server does not answer new upgrade requests, so those clients hang until the process exits.
