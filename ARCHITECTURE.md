# clearpath-ws-gateway: Architecture

Service-level view. For the whole system (dual-plane design, Condense exposure matrix, topic contract, alert algorithms) see [ClearPath ARCHITECTURE.md](https://github.com/SamuSamath/ClearPath/blob/main/ARCHITECTURE.md).

> **Synthetic sandbox only.** Simulated data. Never controls real vehicles or touches live infrastructure.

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
