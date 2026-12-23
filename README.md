# MTO Field

Spring Boot 4.2 / Java 25 **gRPC** service: the live console of a night track possession of the
MTO domain. `mto-maintenance` keeps the record of a shift (its tasks, defects and materials);
`mto-field` keeps the channel open between the devices of the teams on the track and the person in
charge of the possession while it lasts: who is connected and at which kp, which tasks start and
finish and, above all, the **evacuation order with a nominal acknowledgement** from every team.
Informational only: it controls neither voltage nor SCADA.

It is a practice project of gRPC, and it uses the four kinds of call with a real reason for each:
unary (open and close a possession, issue a command), server streaming (the possession board),
bidirectional (the team channel of a device) and client streaming (the backlog a device
accumulated without coverage, uploaded in order outside the live channel).

It is a sibling of [`mto-maintenance`](https://github.com/alexwarrior1991/mto-maintenance), whose
shifts it groups into a possession, published with
[`mto-platform`](https://github.com/alexwarrior1991/mto-platform).
[`mto-gateway`](https://github.com/alexwarrior1991/mto-gateway) does **not** route gRPC: clients
reach the gRPC port directly.

Functional and technical documentation lives in [`docs/`](docs/README.md). Today (Phases 0 to 5)
every RPC works, on one replica or several (a possession's devices spread over them, the board
watched from any, the database as the only truth), with the shifts read from `mto-maintenance`,
every task event passed on to it, the backlog of a cut uploaded through `SyncBufferedEvents`, a
stream closed when its token expires, each technician bound to the crew of the shift (or, without
one, to the team of their token) and each device to the user of its first `Join`, and the night
told to `mto-notification` through an outbox;
[`docs/05-development-roadmap.md`](docs/05-development-roadmap.md) says what is done and what
each next phase adds.

## Requirements

- JDK 25
- PostgreSQL 17 (any 16+ works; `mto-platform` runs 17)
- Docker, for the Testcontainers-backed tests and for the local environment
- Keycloak and `mto-maintenance`, both provided by `mto-platform`
- `grpcurl`, optional, to talk to the service by hand ([`docs/grpc/field-api.md`](docs/grpc/field-api.md))

## Configuration

Everything is read from the environment; `.env.example` lists every variable with its local value.
The ones without a default in the `prod` profile come first:

| Variable | What |
|---|---|
| `DATABASE_URL`, `DATABASE_USERNAME`, `DATABASE_PASSWORD` | Application database (`mto_field`, user `mto_field_user` in `mto-platform`) |
| `KEYCLOAK_ISSUER_URI` | Realm that issues the tokens (`http://auth.mto.local:8082/realms/mto`) |
| `KEYCLOAK_CLIENT_ID`, `KEYCLOAK_AUDIENCE` | `mto-field-api` |
| `KEYCLOAK_TOKEN_URI` | Token endpoint of the realm, for the service account |
| `KEYCLOAK_SERVICE_CLIENT_ID`, `KEYCLOAK_SERVICE_CLIENT_SECRET` | Service account `mto-field-svc` used to call `mto-maintenance` (`maintenance-read` and `maintenance-write`, granted by `apply-partials.sh`) |
| `KEYCLOAK_TOKEN_CONNECT_TIMEOUT`, `KEYCLOAK_TOKEN_READ_TIMEOUT` | Timeouts of the token request of the service account (`2s`, `5s`); Spring Security's default client has none |
| `KEYCLOAK_JWK_SET_CONNECT_TIMEOUT`, `KEYCLOAK_JWK_SET_READ_TIMEOUT` | Timeouts of the download of the JWK Set the JWTs are validated with (`2s`, `3s`; the default is 30 s + 30 s) |
| `DATABASE_POOL_CONNECTION_TIMEOUT` | How long a call waits for a connection of the pool, in ms (`10000`; Hikari's default is 30 s). Past it a unary call is `UNAVAILABLE` (`DATABASE_UNAVAILABLE`) |
| `MTO_MAINTENANCE_URL` | Base URL of `mto-maintenance` (`http://localhost:8083` from the IDE) |
| `SERVER_PORT`, `SPRING_GRPC_SERVER_PORT` | HTTP (Actuator) and gRPC ports inside the process: `8087` / `9094` in `dev`, `8080` / `9090` in the image |
| `APP_PORT`, `APP_GRPC_PORT` | Host ports published by `compose.yaml` here (`8087` / `9094`) |
| `APP_MAINTENANCE_ENABLED` | `true` (default): shifts read from `mto-maintenance`, task events passed on to it; `false`: the `NoOp` client invents the shifts (any id opens a possession) and task events stay `PENDING` |
| `APP_MAINTENANCE_SYNC_RETRY_ENABLED`, `APP_MAINTENANCE_SYNC_RETRY_INTERVAL`, `_MAX_INTERVAL`, `_MAX_ATTEMPTS` | Retry of the task events `mto-maintenance` did not answer: a pass every `PT1M`; an event waits `PT1M` after its first unanswered attempt and twice as long after each one, up to `PT30M`, and after `30` unanswered attempts it is `ABANDONED` (not retried again, WARN, `field.event.sync{outcome="abandoned"}`) |
| `APP_MAINTENANCE_CONNECT_TIMEOUT`, `APP_MAINTENANCE_READ_TIMEOUT`, `APP_MAINTENANCE_CB_*` | Timeouts and the thresholds of the circuit breaker `maintenance` |
| `SPRING_GRPC_SERVER_KEEPALIVE_TIME`, `_TIMEOUT`, `_PERMIT_TIME`, `_MAX_IDLE_TIME` | Transport keepalive (`20s`, `10s`, `10s`; a dead TCP connection is noticed in time + timeout; `permit.time` must not exceed the client's ping interval, 20 s in the simulator, or the server answers `GOAWAY ENHANCE_YOUR_CALM`) and the idle close of a connection without calls (`5m`); not the application heartbeat. grpc-java accepts no keepalive time under 10 s |
| `SPRING_GRPC_SERVER_INBOUND_METADATA_MAX_SIZE` | Metadata the server admits per call (`16KB`), where the JWT travels: the worst-case token of the realm measures about 4963 bytes of metadata, under half (`SecurityLayerTest` reads the limit and fails at half). It was `8KB` until `mto-resources` and the position profiles |
| `SPRING_GRPC_SERVER_REFLECTION_ENABLED` | Server reflection, what `grpcurl` uses: on in `dev`, off in `prod` |
| `SPRING_GRPC_SERVER_SHUTDOWN_GRACE_PERIOD` | Time given to the open streams at shutdown (`30s`) |
| `GRPC_TLS_CERTIFICATE`, `GRPC_TLS_PRIVATE_KEY` | With the `grpc-tls` profile, the PEM certificate and key the gRPC port serves (`file:/etc/mto-field/tls/tls.crt` / `tls.key`, where OpenShift mounts its serving-cert secret); without the profile the port is plaintext and they are not read |
| `APP_FIELD_OUTBOUND_QUEUE_CAPACITY`, `APP_FIELD_WORK_QUEUE_CAPACITY` | Per-stream outbound queue (`256`) and per-device work queue (`64`) |
| `SPRING_TASK_SCHEDULING_POOL_SIZE` | Threads of the scheduled jobs (`4`): a job that waits does not stop the others |
| `APP_FIELD_BOARD_TICK` | How often the board is marked dirty for the liveness to decay (`5s`) |
| `APP_FIELD_TOKEN_EXPIRY_ENABLED`, `APP_FIELD_TOKEN_EXPIRY_SWEEP` | Close a stream or a board watcher with `UNAUTHENTICATED` (`TOKEN_EXPIRED`) when its token expires (`true`, checked every `30s`); the device resumes with a fresh token |
| `APP_FIELD_DEVICE_BINDING_ENABLED` | A `device_id` belongs to the user of its first `Join` while the possession it joined is open (`true`); a `Join` with it by anybody else, a supervisor included, is `PERMISSION_DENIED` (`DEVICE_NOT_YOURS`) and never supersedes the owner's stream |
| `APP_FIELD_TEAM_BINDING_ENABLED`, `APP_FIELD_TEAM_BINDING_CLAIM` | A device may only join a shift whose team code is among the groups of its token (`true`, claim `groups`; `field-supervise` joins any team); `PERMISSION_DENIED` (`TEAM_NOT_ALLOWED`) otherwise |
| `APP_RABBITMQ_ENABLED`, `SPRING_RABBITMQ_HOST`, `_PORT`, `_USERNAME`, `_PASSWORD`, `_VIRTUAL_HOST` | The replica bus over RabbitMQ (`true`; `localhost:5672`, `guest`): the replicas share what is not in the database. With `false` no connection is opened and the replicas learn of each other only through the database |
| `SPRING_RABBITMQ_CONNECTION_TIMEOUT` | How long opening the connection to the broker may take (`5s`; the RabbitMQ client's default is 60 s). The bus and the outbox relay never make a call wait for it |
| `APP_RABBITMQ_REPLICAS_EXCHANGE` | The fanout exchange of the bus (`mto.field.replicas.exchange`); the queue of each replica is `mto.field.replicas.<id>`, exclusive and auto-delete |
| `APP_FIELD_REPLICAS_ID`, `APP_FIELD_REPLICAS_CATCH_UP`, `APP_FIELD_REPLICAS_REMOTE_TTL` | The name of this replica (blank: the host with a random suffix), how often it rereads the database for what the bus did not bring (`2s`), and how long what another replica told counts without being refreshed (`90s`) |
| `MANAGEMENT_HEALTH_RABBIT_ENABLED` | Whether a broker that is down puts the service DOWN (`false`: the database is the truth and the service stays correct, only slower between replicas; the own events wait in the outbox) |
| `APP_RABBITMQ_EVENTS_EXCHANGE` | The topic exchange of the own events for `mto-notification` (`mto.field.exchange`); the queue is the consumer's (`docs/06-messaging.md`) |
| `APP_RABBITMQ_EVENTS_TELEMETRY_EXCHANGE` | The topic exchange of the positions of the vehicles for `mto-resources` (`mto.field.telemetry.exchange`); its queue is `mto-resources`', which is deployed first |
| `APP_FIELD_POSITIONS_ENABLED`, `APP_FIELD_POSITIONS_MIN_INTERVAL` | The kp of a heartbeat, of the vehicle the device said in its `Join`, published to `mto-resources` (`true`, at most every `60s`, never after the team's clear-of-track) |
| `MESSAGING_SIGNATURE_SECRET`, `MESSAGING_SIGNATURE_MODE` | The signature of what is published: HMAC-SHA256 with the secret every service of the platform shares (empty: plain SHA-256), `OPTIONAL` by default; a secret different from `mto-notification`'s sends every message to its dead-letter queue |
| `APP_OUTBOX_ENABLED`, `APP_OUTBOX_IMMEDIATE_DISPATCH`, `APP_OUTBOX_PUBLISHER_FIXED_DELAY`, `APP_OUTBOX_MAX_ATTEMPTS`, `APP_OUTBOX_PASS_TIME_BUDGET`, `APP_OUTBOX_PURGE_RETENTION` | The outbox relay (`true`, dispatch right after the commit with a `5s` poll as safety net, `20` attempts counted when a message is claimed, a pass that drains what there is for at most `30s`, published rows purged after `7d`); `APP_OUTBOX_ENABLED=false` stops only the relay and the events wait in the table |
| `APP_FIELD_EVACUATION_WATCH_ENABLED`, `APP_FIELD_EVACUATION_ACK_TIMEOUT`, `APP_FIELD_EVACUATION_CHECK_EVERY` | The ack watchdog (`true`, `2m`, `30s`): an evacuation whose teams have not all acknowledged after the timeout is told to `mto-notification` once |
| `KEYCLOAK_AUDIENCE_VALIDATION_ENABLED` | `true`; `false` only in the `test` profile |
| `SPRING_FLYWAY_ENABLED`, `SPRING_FLYWAY_LOCATIONS` | Migrations (`classpath:db/migration`) |
| `MANAGEMENT_ENDPOINTS_WEB_EXPOSURE_INCLUDE`, `MANAGEMENT_ENDPOINT_HEALTH_SHOW_DETAILS` | Actuator exposure (`health,info,metrics,prometheus`) and health detail |
| `MTO_TRACING_ENABLED`, `MTO_TRACING_SAMPLING_PROBABILITY`, `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | Tracing (`0.1`, collector of `mto-platform`) |
| `LOGGING_LEVEL_ROOT`, `LOGGING_LEVEL_APP`, `LOGGING_LEVEL_SQL`, `JPA_SHOW_SQL`, `JPA_FORMAT_SQL` | Logging |
| `JAVA_OPTS`, `SHUTDOWN_TIMEOUT`, `APP_VERSION` | JVM options, graceful shutdown timeout (`30s`), the version `/actuator/info` reports |

## Spring profiles

`dev` (HTTP 8087, gRPC 9094, application logs at `DEBUG`, reflection on, health details shown,
maintenance client **on**, pointed at the `mto-maintenance` of `mto-platform` on `8083`; with
`APP_MAINTENANCE_ENABLED=false` the `NoOp` client answers synthetic shifts, so a simulator can use any
shift id), `test` (random ports, audience validation off, maintenance off, board tick 1 s,
`TEST_DATABASE_*` honoured; the suite sets the same things explicitly and does not depend on it) and `prod` (graceful shutdown, no defaults for secrets, URLs
and the database, reflection off, health details hidden). Without `SPRING_PROFILES_ACTIVE` the
application starts in `dev`. `grpc-tls` is added to any of them (`SPRING_PROFILES_ACTIVE=prod,grpc-tls`)
to serve the gRPC port over TLS ([`docs/04-grpc-api.md`](docs/04-grpc-api.md), *Transport: TLS*);
without it the port is plaintext, which is what `grpcurl -plaintext` and the simulator expect.

## Run locally

```bash
cd ../mto-platform && docker compose --profile all up -d && ./keycloak/apply-partials.sh
cd ../mto-field
export SPRING_PROFILES_ACTIVE=dev
export DATABASE_URL=jdbc:postgresql://localhost:5432/mto_field
export DATABASE_USERNAME=mto_field_user DATABASE_PASSWORD=mto_field_password
export KEYCLOAK_ISSUER_URI=http://auth.mto.local:8082/realms/mto
export KEYCLOAK_TOKEN_URI=http://auth.mto.local:8082/realms/mto/protocol/openid-connect/token
export KEYCLOAK_SERVICE_CLIENT_SECRET=mto-field-svc-secret   # keycloak/mto-field-dev.json
./mvnw spring-boot:run
```

`auth.mto.local` must resolve to the host (`127.0.0.1 auth.mto.local` in `/etc/hosts`): the token
`iss` carries that name and the application fetches the JWK Set from it. The HTTP port is only
Actuator; the API listens on the gRPC port, `9094`.

The whole stack, this service included, also runs from `mto-platform` with
`docker compose --profile field up -d` (published image, host ports `MTO_FIELD_PORT` 8087 and
`MTO_FIELD_GRPC_PORT` 9094). `compose.yaml` here builds and runs a local image against that
infrastructure:

```bash
cp .env.example .env    # fill DATABASE_*, KEYCLOAK_SERVICE_CLIENT_SECRET
docker compose up -d --build
```

A second replica is another process with its own ports and name on the same database and broker:

```bash
SERVER_PORT=8088 SPRING_GRPC_SERVER_PORT=9095 APP_FIELD_REPLICAS_ID=field-2 ./mvnw spring-boot:run
```

Devices may connect to either, the board may be watched from either, and the simulator spreads its
devices with `--target localhost:9094,localhost:9095`. On the platform, `--profile field-cluster`
brings `mto-field-2` up (8088 and 9095). [`docs/06-messaging.md`](docs/06-messaging.md) says what
the replicas tell each other and why the database stays the truth.

The database `mto_field` and its user are created by `mto-platform/postgres/init/01-databases.sql`,
which PostgreSQL runs **only when the volume is created**. On a stack that already existed, either
`docker compose --profile all down -v` (data is lost) or, as the platform README documents, recreate
`postgres` so it carries the new variables and run the script again inside the container:

```bash
cd ../mto-platform
docker compose up -d --force-recreate postgres
docker compose exec postgres sh -c 'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -f /docker-entrypoint-initdb.d/01-databases.sql'
```

## The simulator

`src/test/java/com/alejandro/mtofield/simulator` (no Spring) plays the supervisor and the teams
against a running server: it opens a possession, prints every version of the board, heartbeats,
starts and completes tasks, orders the evacuation, acknowledges (except the team told not to),
clears the track, cuts the coverage every N seconds and resumes, and exits with `1` if any device
received a command twice or out of order. Against the platform:

```bash
./mvnw -q test-compile exec:java -Dexec.classpathScope=test \
  -Dexec.args="--mode demo --target localhost:9094 --user campo.responsable --password local --teams 3 --never-ack-team 3 --cut-every 15s --mixed"
```

The simulator's device ids are fixed (`sim-t<team>-d<device>`) and a device belongs to the user of its
first `Join` while that possession is open: run it again with the same `--user`, or close the
possession a killed run left open, or the `Join` is refused with `DEVICE_NOT_YOURS`.

Without Keycloak, the simulator can be the issuer: it serves the JWK Set of the test key on
`localhost:8082` and mints its own tokens, so the server only needs to be told that issuer:

```bash
./mvnw -q package -DskipTests
KEYCLOAK_ISSUER_URI=http://localhost:8082/realms/mto DATABASE_PASSWORD=… MTO_TRACING_ENABLED=false \
  java -jar target/mto-field-*.jar --spring.profiles.active=dev &
./mvnw -q test-compile exec:java -Dexec.classpathScope=test \
  -Dexec.args="--mode demo --local-issuer --teams 3 --never-ack-team 3 --cut-every 15s --mixed --evacuate-after 20s --duration 60s"
```

`--mode supervisor` and `--mode device --shifts …` split the two halves across JVMs; `--help`
lists the options, and [`docs/grpc/field-api.md`](docs/grpc/field-api.md) explains them. Against a
server with the `grpc-tls` profile, `--tls` speaks TLS trusting the system CAs (an OpenShift Route
`reencrypt` with the router's certificate), `--ca <pem>` trusts that CA instead (the cluster's
service CA behind a Route `passthrough` or a `LoadBalancer`) and `--authority <name>` gives the name in
the server's certificate when it is not the target's (`mto-field.<project>.svc`).

After each cut a device resends on the `TeamChannel` the acks and clear-of-track the `Welcome` says
the server lacks, and uploads the work events it lacks through `SyncBufferedEvents`, in order,
buffering the new ones until the `SyncResult` comes back (the summary counts them as
"uploaded as backlog"). With `--state-dir <dir>` each device keeps its own counter, its last applied
command and its unconfirmed uploads in `<dir>/<deviceId>.json` (written whole and atomically) and
resumes from them after the JVM is restarted, as a real tablet would; without it, every start
continues after the watermark the server gives in the `Welcome`, and so does a device whose file is
behind the server. With `--local-issuer` each device's token carries the team of its shift in
the `groups` claim (`--team-codes` for real shifts; the synthetic `T-xxxx` of the `NoOp` client
otherwise), so the team binding of the server is exercised, and `--token-ttl` (default `60m`)
shortens the tokens to watch the server close a stream with `TOKEN_EXPIRED` and the device come
back with a fresh one.

With the maintenance client on (the default of `dev` and of the platform) the simulator's invented
shift ids do not open a possession: pass `--shifts` with the ids of shifts `IN_PROGRESS` in
`mto-maintenance`, or run the server with `APP_MAINTENANCE_ENABLED=false`, as in the second
example. Its task events carry invented order and task ids, which `mto-maintenance` rejects
(`EventResult{REJECTED}`, `MO-404`): with the client off they stay `PENDING_SYNC`.

## Database migrations

Flyway, `src/main/resources/db/migration`. Hibernate validates the schema on boot, so every change
is a new `V<n>__*.sql`. `V1` creates the whole schema: the possession and its shifts, the downstream
commands with their gapless sequence, the acknowledgements and the events the devices upload. `V2`
adds `outbox_message`, the outbox of the own events, and `V3` the `ack_watched_at` mark of the ack
watchdog. Details in [`docs/03-database.md`](docs/03-database.md). There are no Envers tables, on
purpose ([`docs/07-auditing.md`](docs/07-auditing.md)).

## The gRPC API

One service, `mto.field.v1.FieldService` (`src/main/proto/mto/field/v1/field_service.proto`), with
six RPCs: `OpenPossession`, `ClosePossession` and `IssueCommand` (unary), `WatchPossessionBoard`
(server streaming), `TeamChannel` (bidirectional, one stream per device for the whole night) and
`SyncBufferedEvents` (client streaming, the backlog of a cut). Server reflection and the standard health service
are on and open in `dev`; reflection is off in `prod`. There is no HTTP API and no Swagger: the
contract is the `.proto`, summarised in [`docs/04-grpc-api.md`](docs/04-grpc-api.md), and
[`docs/grpc/field-api.md`](docs/grpc/field-api.md) walks through it with `grpcurl`.

## Security

Keycloak resource server, audience `mto-field-api`, for the gRPC server and for Actuator alike.
Permissions are client roles, profiles are realm composites (`mto-field-technician`,
`mto-field-supervisor`, `mto-field-viewer`); see [`keycloak/README.md`](keycloak/README.md). In gRPC there are no verbs
or routes, so the permission of each RPC is a `@PreAuthorize` on its method:

| RPC | Permission |
|---|---|
| `TeamChannel`, `SyncBufferedEvents` | `field-team` |
| `OpenPossession`, `ClosePossession`, `IssueCommand` | `field-supervise` |
| `WatchPossessionBoard` | `field-supervise` or `field-watch` (`mto-field-viewer`: the board and nothing else) |
| `grpc.health.v1.Health/*`, `grpc.reflection.*/ServerReflection/*` | none |
| `/actuator/**` (except health/info) | `ops-metrics` (reads) / `ops-write` (`POST`, `DELETE`) |

A call without a token is `UNAUTHENTICATED`; with a valid token of the realm issued for another
audience, too; with the token but without the role, `PERMISSION_DENIED`. The service account
`mto-field-svc` carries an audience mapper to `mto-maintenance-api`, and
`mto-platform/keycloak/apply-partials.sh` grants it `maintenance-read` and `maintenance-write`.

Dev users (password `local`): `campo.tecnico1` and `campo.tecnico2` (`mto-field-technician`),
`campo.responsable` (`mto-field-supervisor`). A token for a person comes from the password grant
of the client `mto-frontend` of the local realm:

```bash
TOKEN=$(curl -s -X POST http://auth.mto.local:8082/realms/mto/protocol/openid-connect/token \
  -d grant_type=password -d client_id=mto-frontend \
  -d username=campo.responsable -d password=local | jq -r .access_token)
grpcurl -plaintext -H "Authorization: Bearer $TOKEN" \
  -d '{"shift_ids": ["11111111-1111-4111-8111-111111111111"]}' \
  localhost:9094 mto.field.v1.FieldService/OpenPossession
```

Against a server with the `grpc-tls` profile, `-plaintext` goes and the client trusts the server's CA
(`-cacert`), with `-authority` when the certificate is the service's and the address a route's:

```bash
grpcurl -cacert service-ca.crt -authority mto-field.mto-prod.svc \
  -H "Authorization: Bearer $TOKEN" mto-field-grpc.apps.example.com:443 list
```

## Actuator and tracing

`/actuator/health` (with the `liveness` and `readiness` probes) and `/actuator/info` are public;
`metrics`, `prometheus` and `GET /actuator/outbox` (the state of the outbox of the own events) need
`ops-metrics`, and `POST /actuator/outbox` (redrive of the `FAILED` messages) needs `ops-write`. The
circuit breaker `maintenance` reports into the health. Traces go to the OTLP collector of `mto-platform` (`OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`,
`spring-boot-starter-opentelemetry`), with the gRPC server observed
(`spring.grpc.server.observation.enabled`); metrics are scraped from `/actuator/prometheus`, the
OTLP metrics export is off. The metrics of the channel (`FieldMetrics`: `field.streams.open`,
`field.stream.outbound.depth`, `field.stream.not_ready`, `field.work_queue.depth`,
`field.teams.connected`, `field.commands.pending_ack`, `field.command.ack.time`, and
`field.event.sync` tagged by outcome: `synced`, `rejected`, `failed`, `deferred` (the circuit was open and
`mto-maintenance` was not asked) and `abandoned`, the one to alert on) and those of the outbox
(`outbox.messages.pending`, `.in.progress`, `.failed`, `outbox.pending.oldest.age.seconds`,
`outbox.publish.total`, `outbox.claim.lost.total`: a claim another replica took before the publish, which is skipped) are on the same endpoint, and each processed message is one observation (`field.event`, tagged by kind): a span
per call is useless for a stream that lasts the whole night.

## Running tests

```bash
./mvnw test                     # Testcontainers: postgres:17-alpine
./mvnw verify                   # + failsafe: NetworkResilienceIT, with Toxiproxy in Docker
```

`MtoFieldApplicationTests` boots the whole context against a real PostgreSQL and checks the health
and the reflection services over Netty without a token (the local stand-in for `grpcurl list`), and
again with the `grpc-tls` profile and a certificate made by `keytool` in the test (health over TLS, a
plaintext client refused);
`GrpcServiceLayerTest` drives the service over the in-process transport with tokens signed by an
in-test RSA key and validated by the production validator chain. Without Docker, point the suite at
any PostgreSQL:

```bash
TEST_DATABASE_URL=jdbc:postgresql://localhost:5432/mto_field_test \
TEST_DATABASE_USERNAME=mto_field TEST_DATABASE_PASSWORD=mto_field ./mvnw test
```

Without Docker and without that variable the PostgreSQL-backed tests are skipped, not failed.

`NetworkResilienceIT` puts a [Toxiproxy](https://github.com/Shopify/toxiproxy) between a device
and the real Netty server and cuts, slows, narrows and mutes the connection (cut mid-evacuation,
latency with jitter and 16 KB/s, a peer that goes silent without closing, a client pinging within
the permitted rate). With Docker it starts the `ghcr.io/shopify/toxiproxy` container; without it,
run a `toxiproxy-server` (a static binary from its releases) and point the IT at it:

```bash
toxiproxy-server -host 127.0.0.1 -port 8474 &
TOXIPROXY_URL=http://127.0.0.1:8474 TEST_DATABASE_URL=… TEST_DATABASE_USERNAME=… TEST_DATABASE_PASSWORD=… ./mvnw verify
```

Without Docker and without `TOXIPROXY_URL` the IT is skipped. Two of its scenarios wait for the
server keepalive, which grpc-java does not let go under 10 s, so the IT takes about forty seconds.

`RabbitReplicaBusIT` runs the replica bus against a real RabbitMQ: the `rabbitmq:4-management-alpine`
container with Docker, or a broker at `TEST_RABBITMQ_URI` (`amqp://user:password@host:5672/`)
without it; skipped with neither. The rest of the replica behaviour needs no broker:
`ReplicaClusterTest` starts two replicas in one JVM over an in-memory bus (and cuts it to watch the
catch-up tick), and `MessagingLayerTest` covers the bus itself with a mocked template, and, since
Phase 5, the envelope of the own events (the actor of the token, the possession code as
correlation, the hash over the seven original keys). The outbox of the own events has its own tests
under `infrastructure/messaging/outbox` (`OutboxRelayDataJpaTest` against PostgreSQL,
`OutboxWiringTest`, `OutboxRabbitPublisherTest`…), `OutboxRabbitIT` publishes with confirms against
the same RabbitMQ container (or `TEST_RABBITMQ_URI`) and reads the message back, and
`MessagingContractExamplesTest` builds each of the six events with the real factory and compares it
with its example in `docs/messaging/examples/`, the contract `mto-notification` copies
(`MESSAGING_EXAMPLES_WRITE=true ./mvnw test -Dtest=MessagingContractExamplesTest` regenerates them).

## Roadmap

Phase 0 (done): skeleton, contract, schema, security, image, compose and CI. Phase 1 (done): every
RPC but `SyncBufferedEvents`, the streams core, the board and the simulator. Phase 2 (done): the
REST client of `mto-maintenance` with the service account and the circuit breaker, the shifts of a
possession read from it, every task event passed on, reconciled and retried. Phase 3 (done):
`SyncBufferedEvents` and the backlog rule, the close of a stream whose token expired, the keepalive
and the limits documented and measured, the Toxiproxy IT, the team of the token by the groups
claim. Phase 4 (done): several replicas over a RabbitMQ fanout, with the database as the only truth
and a catch-up tick that rereads it, the second replica on the platform and the simulator spread
over several targets. Phase 5 (done): the night told to `mto-notification` (the own events through
an outbox and the exchange `mto.field.exchange`, the ack watchdog, the supervisor's profile with the
bell and the activity log) and the simulator's own counter per device (`--state-dir`). The detail is
in [`docs/05-development-roadmap.md`](docs/05-development-roadmap.md).
