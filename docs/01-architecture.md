# 01 · Architecture

## Stack

Java 25, Spring Boot 4.2, Spring gRPC (grpc-java on Netty; in-process transport for the tests),
protobuf (`protobuf-maven-plugin` from Boot's plugin management, `src/main/proto`), Spring Data JPA,
Flyway, PostgreSQL, Lombok, Spring Security (OAuth2 resource server on both the gRPC server and the
HTTP chain, OAuth2 client for the outgoing service account), Spring `RestClient` + Spring Cloud
CircuitBreaker (Resilience4j) for `mto-maintenance`, Micrometer/OpenTelemetry,
Testcontainers. On purpose **without** MapStruct (protobuf builders are not beans; the mapping is
by hand), springdoc (there is no HTTP API) and Envers (`07-auditing.md`); AMQP is the replica bus and the outbox (`06-messaging.md`).

## Layers

```
com.alejandro.mtofield
├── grpc.v1                 generated from src/main/proto/mto/field/v1/field_service.proto (java_package)
├── configuration
│   ├── security            SecurityConfiguration (HTTP chain: Actuator only; JwtDecoder; the static jwtValidator),
│   │                       GrpcSecurityConfiguration (the global AuthenticationProcessInterceptor),
│   │                       KeycloakJwtAuthenticationConverter, JwtAudienceValidator, SecurityProperties, SecurityRoles,
│   │                       SecurityAuthorityPrefixes, JwtClaimNames, CurrentUserService
│   └── grpc                GrpcServerConfiguration: virtual-thread executor of the server + fieldStreamExecutor
└── infrastructure.grpc     FieldGrpcService (@GrpcService, @PreAuthorize per RPC), GrpcErrors (Status + google.rpc.ErrorInfo)
```

And the three layers of `mto-maintenance`:

```
├── domain.model            PossessionStateMachine, PossessionRules, TeamLiveness, CommandAckSummary (no Spring, no JPA)
├── application
│   ├── dto                 snapshots and drafts the gRPC layer and the services exchange (never protobuf, never entities)
│   ├── event               CommandCommitted, PossessionClosed (Spring application events, delivered AFTER_COMMIT),
│   │                       CommandsFannedOut (the dispatcher wrote to the streams of a possession)
│   ├── replicas            ReplicaMessage (what a replica tells the others), ReplicaEnvelope (its JSON shape), ReplicaId
│   ├── exception           business exceptions mapped to a gRPC Status by the advice
│   ├── mapper              ProtoJson (a message as canonical JSON and back), ProtoTimestamps
│   ├── service             PossessionService, FieldCommandService, FieldEventService, FieldEventSynchronizer,
│   │                       FieldEventSyncRetryService, PossessionBoardService, LivenessRegistry, MaintenanceClient,
│   │                       FieldCodeGenerator, ReplicaBus, ReplicaMessageHandler, RemoteDeviceStates, DomainEventPublisher,
│   │                       EvacuationAckWatchdog; the ports DeviceStreamPresence and BoardPublisher, implemented by the gRPC layer
│   ├── dto.messaging       AsynchronousMessage, DomainEvent, MessageActor, MessageActorKind: the envelope shared with the siblings
│   └── service.impl        package-private implementations; MaintenanceEventSynchronizer (the client on) or
│                           PendingSyncEventSynchronizer and NoOpMaintenanceClient (app.maintenance.enabled=false),
│                           FieldEventSyncRetryServiceImpl, InMemoryLivenessRegistry, InMemoryRemoteDeviceStates,
│                           NoOpReplicaBus and NoOpDomainEventPublisher (app.rabbitmq.enabled=false), FieldEvents (the own events,
│                           built in one place), EvacuationAckWatchdogImpl
├── infrastructure
│   ├── persistence.entity | .repository     Possession, PossessionShift, FieldCommandRecord, CommandAckRecord, FieldEventRecord;
│   │                       SessionAdvisoryLock (one sync-retry pass at a time over the replicas)
│   ├── grpc.advice         FieldGrpcExceptionAdvice: exception -> Status + google.rpc.ErrorInfo
│   ├── grpc.mapper         FieldProtoMapper: DTO -> protobuf by hand
│   ├── grpc.stream         DeviceStream, DeviceStreamRegistry (streams and the lane of each possession), CommandDispatcher,
│   │                       TeamChannels (the TeamChannel session), SyncSessions (the SyncBufferedEvents session), DeviceWorkQueues,
│   │                       CatchUpProbe (test seam), ReplaySource, BoardWatcher, BoardWatcherRegistry, PossessionLifecycleListener,
│   │                       TeamBinding (the team of the token), DeviceBinding (the device of the user), TokenExpirySweeper (closes what its token no longer covers),
│   │                       ReplicaRelay (this replica among the others: what it tells, what it applies, the catch-up tick)
│   ├── messaging.replicas  RabbitReplicaBus, ReplicaMessageConsumer, ReplicaEnvelopeCodec, ReplicaRabbitMqNames (the bus over RabbitMQ)
│   ├── messaging.outbox    the outbox of the own events (the copy of mto-configuration's core/outbox: OutboxMessage, the relay,
│   │                       OutboxRabbitPublisher with confirms, metrics, purge, endpoint, tracing), AsynchronousMessageFactory,
│   │                       MessageContextResolver, MessagingCorrelation, OutboxDomainEventPublisher
│   ├── messaging.rabbitmq  FieldRabbitMqNames: the exchange, the routing keys and the event types of the contract
│   └── maintenance         RestClientMaintenanceClient: the REST API of mto-maintenance with the service account, inside the circuit
└── configuration           grpc.FieldProperties (app.field.*), maintenance.MaintenanceProperties (app.maintenance.*) and
                            MaintenanceClientConfiguration (the RestClient with the bearer, the circuit 'maintenance', the client),
                            replicas (ReplicaId, the NoOp bus, and ReplicasRabbitConfiguration: the fanout, the queue of this
                            replica, the listener container, the Rabbit bus; app.rabbitmq.*),
                            rabbitmq (FieldEventsRabbitConfiguration: the topic exchange of the own events; app.rabbitmq.events.*),
                            outbox (OutboxConfiguration: every outbox piece as a @Bean; app.outbox.*),
                            messaging (MessagePayloadSignature, the signer; app.messaging.signature.*),
                            scheduling (board tick; the sync retry; the token-expiry sweep; the replica catch-up tick; the ack watchdog),
                            metrics.FieldMetrics, ClockConfiguration, JPA auditing
```

Rules that keep the layers honest:

- `FieldGrpcService` talks to service interfaces and maps DTOs to protobuf; entities never reach
  the gRPC layer, and protobuf never reaches the services. `Possession`, `FieldCommand` and
  `CommandAck` exist as generated messages, so the entities that clash carry the suffix `Record`.
- A business rule that closes a call is an exception translated by the advice; one that answers a
  message inside a stream is an in-band `EventResult{REJECTED}`, never a `Status`; a failure of
  the server applying one is the opposite, a retryable `Status` (`UNAVAILABLE`,
  `EVENT_NOT_APPLIED`) and never a `REJECTED`, because nothing was stored.
- Idempotency and ordering live in the writing SQL statement (`on conflict do nothing`,
  `update ... where ... returning`), never in a read-then-write.
- The streams core never writes to an observer from the offering thread, and never trusts the
  `SecurityContext` in a thread it created (`CLAUDE.md`, *Streams*).

## Threads

Boot does not give the gRPC server virtual threads on its own: `GrpcServerConfiguration` provides
a `GrpcServerExecutorProvider` with a virtual thread per task, which is what hundreds of streams
that spend the night waiting want; grpc-java serializes the callbacks of a call, so the order per
stream is kept. A second executor, `fieldStreamExecutor`, takes what the service moves off the
callback thread: the catch-up of a stream, the dispatch of commands after commit, the recompute of
the board. Tomcat (Actuator) and the scheduled tasks use `spring.threads.virtual.enabled`.

The `@Scheduled` jobs (the board tick, the replica catch-up tick, the token-expiry sweep, the sync
retry, the ack watchdog and the relay, the metrics and the purge of the outbox) run on a pool of
`spring.task.scheduling.pool.size` threads (`SPRING_TASK_SCHEDULING_POOL_SIZE`, 4), virtual or not,
built by `SchedulingConfiguration`. Boot's own scheduler runs every `fixedDelay` job on a single
thread — its `SimpleAsyncTaskScheduler` with virtual threads, a one-thread pool without — so a sync
retry waiting for a slow `mto-maintenance`, or a relay waiting for the broker's confirm, stopped
the catch-up tick (the guarantee between replicas) and the sweep that closes the streams of an
expired token. A job still never overlaps itself. The catch-up tick has no scheduler of its own:
only the retry and the relay can wait on the network, and the rest wait on the database, without
which the tick could reread nothing either. The `outbox-dispatch` thread of the immediate dispatch
is not one of these: it stays one platform thread of its own.

## Deadlines of what this service waits for

Nothing that waits for Keycloak, for `mto-maintenance`, for a database connection or for the broker
waits without a limit:

| Wait | Limit | Property (variable) |
|---|---|---|
| The JWK Set the JWTs are validated with (lazy, cached by Spring Security) | connect 2 s, read 3 s (Spring Security's default is 30 s + 30 s) | `app.keycloak.http.jwk-set-connect-timeout`, `jwk-set-read-timeout` (`KEYCLOAK_JWK_SET_*`) |
| The token of `mto-field-svc` (`client_credentials`) | connect 2 s, the whole answer 5 s (Spring Security's default client has **no** timeout) | `app.keycloak.http.token-connect-timeout`, `token-read-timeout` (`KEYCLOAK_TOKEN_*`) |
| Each call to `mto-maintenance` | connect 2 s, read 10 s, and 10 s for the whole call in the circuit `maintenance` | `spring.http.clients.*` (`APP_MAINTENANCE_CONNECT_TIMEOUT`, `APP_MAINTENANCE_READ_TIMEOUT`), `app.maintenance.circuit-breaker.timeout` |
| A connection of the pool | 10 s (Hikari's default is 30 s) | `spring.datasource.hikari.connection-timeout` (`DATABASE_POOL_CONNECTION_TIMEOUT`) |
| Opening the connection to RabbitMQ | 5 s (the RabbitMQ client's default is 60 s; its AMQP handshake with a broker that accepts and does not answer is cut at 10 s by the client itself) | `spring.rabbitmq.connection-timeout` (`SPRING_RABBITMQ_CONNECTION_TIMEOUT`) |

`KeycloakHttpClients` builds the first two as Spring Security builds its defaults (the same message
converters and OAuth2 error handler for the token, the same `RestTemplate` for the JWK Set) with the
timeouts added; they are the classes of `mto-resources`, with the same names. Before, a Keycloak that
accepted the connection and never answered the token request was only cut by the time limiter of the
circuit, which abandons the thread still hanging. A token request that times out is an
`OAuth2AuthorizationException`, which the client turns into `MaintenanceUnavailableException` like any
other outage. A JWK Set that cannot be downloaded is `UNAUTHENTICATED` for that call, as before, only
sooner: there is no outage tolerance for it.

A call that gets no database connection (the pool exhausted past its timeout, or the database down)
wrote nothing and can be repeated: a unary call answers `UNAVAILABLE` with the reason
`DATABASE_UNAVAILABLE` (`FieldGrpcExceptionAdvice`; it was `UNKNOWN`), and a message inside a stream
closes it with `UNAVAILABLE EVENT_NOT_APPLIED`, as any server failure applying it does.

**No HTTP call is made with a database transaction open.** `PossessionService.open` and
`refreshCrew` read the shifts from `mto-maintenance` first and open their transaction afterwards
(`02-domain-model.md`); the task events are told from the work queues and the retry, which hold no
connection while they wait.

No global `lock_timeout`, on purpose. The row locks here are part of the rules and short: the
possession row serializes the command counter, the close and the count of who is still on the track,
for the length of one statement or one small transaction, and the retry pass takes a session advisory
lock without waiting (`pg_try_advisory_lock`). A global timeout would turn an evacuation order that
queued behind another command into an error, which is the one thing this service must not do.

## Integrations

| Direction | Peer | Mechanism |
|---|---|---|
| Inbound | devices, the simulator, the supervisor's console | gRPC on `9094` (host) / `9090` (container), plaintext or TLS with the `grpc-tls` profile, JWT of the `mto` realm with audience `mto-field-api` in the `Authorization` metadata |
| Outbound | `mto-maintenance` | REST (`/api/v1/maintenance`: the shift of a possession, the task of an order, its start and its completion), service account `mto-field-svc` (`client_credentials`, token requested at the first call), circuit breaker `maintenance` that ignores the business rejections; `app.maintenance.enabled=false` swaps it for a `NoOp` client with synthetic shifts |
| Between replicas | RabbitMQ (`mto-platform`) | The fanout `mto.field.replicas.exchange`, transient, what is not in the database (`06-messaging.md`) |
| Outbound | `mto-notification` | The own events on `mto.field.exchange` (`mto.field.possession.<event>`), through the outbox with publisher confirms, signed with the shared secret; no queue here (`06-messaging.md`, *Published events*) |

## Cross-cutting

- **Security**: the HTTP chain covers Actuator only; the gRPC interceptor leaves health and
  reflection open and authenticates everything else; the permission of each RPC is a
  `@PreAuthorize` (`04-grpc-api.md`, *Security*).
- **Errors**: inside a stream, in-band `EventResult`s; what closes a call is a `Status` with a
  `google.rpc.ErrorInfo` (`reason`, `domain mto-field`) via `StatusProto` (`04-grpc-api.md` lists
  the reasons).
- **Observability**: Actuator health/info public; metrics and prometheus behind `ops-metrics`;
  traces by OTLP with the gRPC server observed; one observation (`field.event`, tagged by kind)
  per processed message rather than a span per hour-long call. The channel metrics live in
  `FieldMetrics`: `field.streams.open`, `field.stream.outbound.depth`, `field.stream.not_ready`
  (time with commands waiting and the transport not ready), `field.work_queue.depth`,
  `field.teams.connected`, `field.commands.pending_ack` and `field.command.ack.time` (issued →
  acknowledged).
