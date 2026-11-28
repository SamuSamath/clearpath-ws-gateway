# clearpath-ws-gateway: Architecture

Service-level view. For the whole system (dual-plane design, Condense exposure matrix, topic contract, alert algorithms) see [ClearPath ARCHITECTURE.md](https://github.com/SamuSamath/ClearPath/blob/main/ARCHITECTURE.md).

> **Synthetic sandbox only.** Simulated data. Never controls real vehicles or touches live infrastructure.

## Condense pipeline

This repository (highlighted) is the Output Connector. Full schemas, the matrix and the algorithms are in the [system architecture](https://github.com/SamuSamath/ClearPath/blob/main/ARCHITECTURE.md).

```mermaid
flowchart TB
  subgraph EDGE["Frontend Edge (Vercel)"]
    UI_DASH["Control Room Dashboard<br/>Live Map • 220 Fleet • Junction Console"]
    UI_MOBILE["Mobile SMS Deep Links<br/>/live/:segment • /junction/:id"]
  end
  subgraph CONDENSE["Condense Streaming Platform (Docker Containers • PORT=8080)"]
    GW["clearpath-ws-gateway<br/>Output Connector • Expose HTTP(s): ON<br/>SnapshotCache RAM • 50ms WS Micro-Batcher"]
    KAFKA[("Condense Apache Kafka (SASL_PLAINTEXT)<br/>no-name_.ambulance-telemetry<br/>no-name_.road-users-state<br/>no-name_.junction-state<br/>no-name_.routed-alerts")]
    ROUTER["clearpath-corridor-router<br/>Custom Transform • Expose HTTP(s): OFF<br/>SEG-* Filter • Heading Dot-Product • 1x SMS Dedup"]
    SIM["clearpath-corridor-simulator<br/>Input Connector • Expose HTTP(s): ON<br/>BLR-CORRIDOR-01 • 220 Vehicles • 4 Junctions"]
  end
  UI_DASH & UI_MOBILE <-->|"WSS Real-Time Frames<br/>(INITIAL_SNAPSHOT, TELEMETRY_TICK, ROUTED_ALERT)"| GW
  UI_DASH & UI_MOBILE -.->|"HTTPS Operator Commands<br/>(POST /api/emergency, /speed, /clear, /gps/live, /reset)"| GW
  GW -.->|"Internal HTTPS BFF Proxy (SIMULATOR_URL)<br/>Human-Triggered Control Plane Only"| SIM
  SIM -->|"Produces 3 Telemetry Topics"| KAFKA
  KAFKA -->|"Consumes 3 Topics"| ROUTER
  ROUTER -->|"Produces Filtered Alerts"| KAFKA
  KAFKA -->|"Consumes All 4 Topics"| GW
  classDef client fill:#e0f2fe,stroke:#0284c7,stroke-width:2px,color:#0f172a
  classDef connector fill:#e0e7ff,stroke:#4f46e5,stroke-width:2px,color:#0f172a
  classDef transform fill:#fef3c7,stroke:#d97706,stroke-width:2px,color:#0f172a
  classDef kafka fill:#dcfce7,stroke:#16a34a,stroke-width:2px,color:#0f172a
  classDef activeService stroke:#1d4ed8,stroke-width:4px
  class UI_DASH,UI_MOBILE client
  class GW,SIM connector
  class ROUTER transform
  class KAFKA kafka
  class GW activeService
```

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

## Role

Condense **Output Connector** and the browser's only backend. It keeps a warm in-memory snapshot, pushes live frames over WebSocket, and proxies control calls to the simulator. It holds no database.

## Components

```mermaid
flowchart LR
  K[(four input topics)] --> CONS[KafkaAlertConsumer]
  CONS --> CACHE[SnapshotCache]
  CONS --> BATCH[RoadUserBatcher 50 ms]
  CONS --> BC[WebSocketBroadcaster]
  BATCH --> BC
  BC <-->|WSS| UI[Browser]
  UI -->|REST| HTTP[GatewayHttpServer]
  HTTP --> CACHE
  HTTP -->|SIMULATOR_URL| SIM[Simulator control API]
```

| Module | Responsibility |
|---|---|
| `src/messaging/KafkaAlertConsumer.js` | consume four topics; route to cache, batcher and broadcaster |
| `src/messaging/RoadUserBatcher.js` | 50 ms micro-batch of road-user updates |
| `src/state/SnapshotCache.js` | ambulance, road users, junctions, alerts, SMS record, metrics |
| `src/ws/WebSocketBroadcaster.js` | WebSocket server; `INITIAL_SNAPSHOT` per client; fan-out |
| `src/api/GatewayHttpServer.js` | `GET /health`; REST proxy to the simulator |

## Inputs

| Topic | Key | Gateway action |
|---|---|---|
| `<TEAM_PREFIX>.ambulance-telemetry` | `ambulance_id` | update snapshot; `TELEMETRY_TICK` |
| `<TEAM_PREFIX>.road-users-state` | `user_id` | update snapshot; batched into `ROAD_USERS_TICK` |
| `<TEAM_PREFIX>.junction-state` | `junction_id` | update snapshot; `JUNCTION_UPDATE` |
| `<TEAM_PREFIX>.routed-alerts` | `recipient_id` | update alerts and SMS record; `ROUTED_ALERT` |

Consumer group: `<TEAM_PREFIX>ws-gateway-group`.

## WebSocket frames

| Frame | When | Data |
|---|---|---|
| `INITIAL_SNAPSHOT` | on connect, to that client only | `{ ambulance, roadUsers, junctions, alerts, smsAlerts, stats }` |
| `TELEMETRY_TICK` | each ambulance message | ambulance telemetry |
| `ROAD_USERS_TICK` | every 50 ms when updates arrive | array of road-user states |
| `JUNCTION_UPDATE` | each junction message | junction state |
| `ROUTED_ALERT` | each alert | routed alert |
| `PIPELINE_STATS` | every 2 s | exactly six keys |

`smsAlerts` is an object keyed by `recipient_id`. It matches `InitialSnapshot` in the frontend types.

## Cache rules

- `CLEARED` removes the recipient from `alerts` and leaves `smsAlerts` unchanged.
- `sms_deduplicated` counts only non-CLEARED alerts with `send_sms_now: false`.
- `corridor_matched` and `off_route_dropped` count road-user messages by `segment_id` prefix.
- `ingested_events_per_sec` is the count over a 5 s window divided by 5.
- `latency_ms` is `max(0, now - telemetry timestamp)`.
- Reset (`/api/sim/reset`) clears alerts and metrics only after the simulator answers 2xx. Road users, junctions and the ambulance are kept.

## REST proxy

| Gateway path | Simulator path |
|---|---|
| `POST /api/emergency` | `/api/emergency` |
| `POST /api/sim/speed` | `/api/sim/speed` |
| `POST /api/sim/reset` | `/api/sim/reset` |
| `POST /api/junction/:junctionId/clear` | `/api/junction/:id/clear` |
| `POST /api/gps/live` | `/api/gps/live` |

The gateway relays the upstream status and body. An unreachable simulator returns `502 { "error": "simulator unreachable" }`.

## Condense settings

| Setting | Value |
|---|---|
| Role | Output Connector |
| Expose HTTP(s) | ON (the browser connects here) |
| Expose TCP | OFF |
| PORT | 8080 (local runs use 8082) |
| Consumer group | `<TEAM_PREFIX>ws-gateway-group` |
| Environment variable names | Kafka variables as in the router, plus `TEAM_PREFIX`, `PORT`, `SIMULATOR_URL` |

Expose settings are per the team deployment specification and are not verified in the Condense console.

## Limitations

- One ambulance slot in the snapshot: the gateway shows the last ambulance it received. Multi-ambulance support would need a change here.
- After a restart the snapshot starts empty and refills from the next messages.
- After `close()` the WebSocket server does not answer new upgrade requests, so those clients hang until the process exits.
- The browser overwrites `stats.latency_ms` with its own measurement on each `TELEMETRY_TICK`.
