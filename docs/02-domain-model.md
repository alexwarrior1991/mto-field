# 02 · Domain model

The schema of `V1` holds every concept below; the rules live in `domain/model` and the services in
`application/service` (`01-architecture.md`).

## Possession (`possession`)

The blocking of a track for one night, grouping one or more shifts of `mto-maintenance`. `code`
`PO-000001` from a sequence; `status` `OPEN` → `CLOSED`; `shift_date`; `ends_at` (the possession
window, by default the earliest `plannedEnd` of its shifts); `opened_at`/`opened_by`;
`closed_at`/`closed_by`; `forced` with its `close_reason`; and `next_command_seq`, the counter of
the downstream sequence.

Rules (`PossessionRules` and `PossessionStateMachine`):

| Transition | Rules |
|---|---|
| `open` | at least one shift, none repeated, all on the same date, none `CLOSED` or `CANCELLED` in `mto-maintenance`; a shift cannot be in two open possessions (`uq_possession_shift_open`); shifts are read through `MaintenanceClient` (synthetic ones while the client is off) |
| `close` | needs `all_clear` (every shift clear of track) unless `force`; `force` needs a `reason` and leaves `forced=true` only if someone was still on the track; a closed possession cannot be closed again; the close takes the same row lock as the command counter, so a command being issued finishes first or sees the possession closed; after commit it ends every open stream of the possession with `onCompleted` and sends the last board |
| `ends_at` | a `WindowChanged` issued through `IssueCommand` also updates the possession's `ends_at`: the `Welcome` of a later `Join` and the board carry the new window |

## Shifts of a possession (`possession_shift`)

One row per `MaintenanceShift` grouped: the `shift_id` of `mto-maintenance` and a snapshot of what
the board and the acknowledgements name (`shift_code`, `team_code`, `team_name`, `planned_end`).
Since `V4` it also copies the crew of the shift (`crew_usernames`: the username of its leader, its
supervisor and each lineman, from `mto-resources` through `mto-maintenance`), its vehicles
(`vehicle_ids`), its tracks and its execution package. A `Join` is checked against them: with a crew,
the `preferred_username` of the token has to be in it (a substitute joins without touching the realm);
without one (a local team, an older `mto-maintenance`), the team code has to be among the groups of the
token, as before (`app.field.team-binding`); a supervisor joins any (`04-grpc-api.md`, *Security*). A
`Join` that does not find the person rereads the shift once and keeps its crew of now.
`mto-maintenance` is always asked **outside** the database transaction, at opening and at that
reread: the shifts are read first, and only then the transaction opens (at a reread, a second one that
looks the open shift up again, so a possession closed meanwhile is not written). What was read is a
snapshot either way, and the partial unique index still decides, inside the transaction, that a shift
is not in two open possessions.
`open` copies the possession's state only for the partial unique index. `clear_of_track_at`, `_by`
and `_device` record the team's clear-of-track, with `earthing_removed`; it is written once
(`update ... where clear_of_track_at is null`), and `all_clear` is every shift having it.

## Devices (`device_binding`)

A device is a `device_id` its client chooses, and it is **of the user who joined with it first**
(`V5`): one stream, one upload sequence and one watermark hang from that id, so whoever joins with it
acts as that device. While the possession it was bound in is open, a `Join` of another user with it
is refused (`DEVICE_NOT_YOURS`) on both streams, a supervisor's too, before any stream is registered;
the same user joins again freely, also in another possession. When that possession closes the device
is free and the next user to join takes it: a tablet changes hands between nights, never during one.
The database decides, in one statement (`03-database.md`); `app.field.device-binding.enabled=false`
switches it off (`04-grpc-api.md`, *Security*, with what it does not cover).

## Commands (`field_command`)

What the server sends down a `TeamChannel`, append-only. `sequence` is **gapless per possession
and committed in order**: `next_command_seq` is incremented with `update ... returning` inside the
command's transaction, so the row lock holds until commit and a rollback leaves no hole. `kind`
`WINDOW_CHANGED`, `EVACUATE_NOW`, `SUPERVISOR_MESSAGE` (issued by the supervisor through
`IssueCommand`) or `EVENT_RESULT` (the asynchronous answer to an uploaded event). `target_shift_id`
`NULL` is a broadcast to every shift of the possession; an `EventResult` targets the shift of the
device that uploaded the event. `requires_ack` marks the commands whose acknowledgement the board
tracks (the evacuation order above all); an `EventResult` never requires one. `idempotency_key`,
only on the supervisor's commands: a retry of `IssueCommand` with the same key returns the same
`command_id` and `sequence` without a new row. `payload` is the whole `FieldCommand` as JSON, and
resumption resends it as stored.

## Acknowledgements (`command_ack`)

One per command and **team** (`shift_id`): any device of the team counts, and the first one wins
(`on conflict do nothing`). `acked_by` is the username of the token, `device_id` where it came
from, `accepted` with an optional `reason`; an acknowledgement with `accepted=false` still counts as the
team having answered (the record keeps why). An acknowledgement of a command that is not of that
possession, or does not require one, is answered in-band with `EventResult{REJECTED}`; the time
from issue to the first acknowledgement feeds `field.command.ack.time`.

The board summarises them per command (`CommandAckSummary`): `acked_by`, `pending` (no
acknowledgement yet), `sent_to` (pending, but written to a live stream: enqueued, not necessarily
delivered; a device that resumed declaring `last_command_sequence` at or past the command counts
too) and `queued_for` (pending and without a stream: it will arrive on resumption). A targeted
command counts only its shift.

## Events (`field_event`)

What a device uploads, append-only, unique per `(device_id, sequence)`: a duplicate is answered
with the stored outcome and applies nothing. `sequence` is monotonic per device and `> 0`; a
heartbeat travels with `0` and is not stored. `kind` `TASK_STARTED`, `TASK_COMPLETED`,
`COMMAND_ACK`, `CLEAR_OF_TRACK`; `occurred_at` is the device's clock, `received_at` the server's;
`reported_by` the username of the token; `payload` the whole `TeamMessage`.

`sync_status` says what happens with it next:

| Status | Meaning |
|---|---|
| `NOT_REQUIRED` | applied here (an acknowledgement, a clear-of-track) |
| `PENDING` | a task event waiting for the per-device work queue to pass it on to `mto-maintenance`; it belongs to that queue |
| `SYNCED` | `mto-maintenance` recorded it (`synced_at`) |
| `FAILED` | `mto-maintenance` did not answer, or the retry took the event over from a work queue that did not get to it in time; it belongs to the retry, after `next_attempt_at` (`sync_attempts`, `last_error`) |
| `REJECTED` | `mto-maintenance` said no; not retried |
| `ABANDONED` | `mto-maintenance` did not answer any of the `sync-retry.max-attempts` attempts (`V6`); terminal like `REJECTED`: not retried, and it no longer holds the later events of its device |

Each uploaded event gets an `EventResult` back on the stream: `APPLIED`, `REJECTED` (with the
reason) or `PENDING_SYNC`. A task event is stored `PENDING` and queued; the per-device work queue
passes it on to `mto-maintenance` and answers `APPLIED` or `REJECTED` (with `<code>: <message>` of
`mto-maintenance`), or `PENDING_SYNC` when `mto-maintenance` did not answer, in which case the
event is `FAILED` and the retry answers when it resolves. A lost answer (`start` and `complete`
are not idempotent there) is reconciled by reading the task: a start with the task already in
progress or completed, and a completion with the task already completed, count as applied
(`CLAUDE.md`, *Synchronization with `mto-maintenance`*). With the client off every task event
stays `PENDING` and is answered `PENDING_SYNC`. A resent task event is answered from its stored
status: `PENDING`/`FAILED` → `PENDING_SYNC`, `SYNCED` → `APPLIED`, `REJECTED` → `REJECTED` with its
reason, `ABANDONED` → `REJECTED` with `SYNC_ABANDONED: …`. `Welcome.last_applied_sequence` is the
**contiguous** watermark of the device's events, so a device knows what to resend after a cut.

Who tells `mto-maintenance` about a task event is decided by its row, never by reading and then
writing, because neither `start` nor `complete` is idempotent there:

- **The work queue claims its event before the first attempt** (`claimFirstAttempt`: a conditional
  `UPDATE … WHERE sync_status = 'PENDING'` that pushes `next_attempt_at` forward). Zero rows means
  the retry took it over, and the queue skips it.
- **The retry claims each due event before telling it** (`claimForRetry`: `UPDATE … SET sync_status
  = 'FAILED', next_attempt_at = <lease> WHERE sync_status IN ('PENDING', 'FAILED') AND
  next_attempt_at <= now`). A `PENDING` event past its `next_attempt_at` is one its queue did not
  get to (the replica died, or the queue fell behind a backlog uploaded at once): turning it
  `FAILED` is what takes it away from the queue. Zero rows means the queue holds or resolved it:
  the retry skips it and whatever else of that device is in the batch.
- **The claim is a lease**: `next_attempt_at` moves to now + the retry interval + twice the client
  timeout (an attempt is at most the call and the read of the task). A replica that dies with an
  event claimed leaves it due again when the lease runs out. Claiming is not an attempt:
  `sync_attempts` counts the answers that did not come.
- **The retry never overtakes a device's queue**: a due event is not offered while its device has
  an earlier one (a lower `sequence`) unresolved and not yet due, which is in flight in its queue
  or waiting for its next attempt.
- **An unanswered event holds its device, not the others.** When `mto-maintenance` does not answer an
  event, the pass skips what is left of that device (the order between the start and the end of a
  task is kept for the next pass) and goes on with the other devices. It used to stop altogether at
  the first one, so a single event `mto-maintenance` could not answer (a 500 for that task) kept every
  team of the night from synchronizing. The whole pass stops only at a general outage: the circuit
  open (nobody is asked, and **no attempt is counted**: `deferRetry`), or two events in a row without
  an answer.
- **The devices whose oldest unresolved event has fewer attempts go first** (`findDueForSync`: ordered
  by the `sync_attempts` of each device's head, then by arrival; every event of a device shares its
  head's key, so a device keeps its own order, and between devices the order does not matter). The
  pass gives up at two unanswered events in a row, and in plain order of arrival a head of events
  `mto-maintenance` never answers (with the 30-minute ceiling, some sixty of them are due at any
  time) spent those two attempts in every pass and the healthy events of other devices, arrived
  later, were never reached. Now what is new goes ahead of the veterans of the backoff, so two fresh
  events in a row without an answer do mean a general outage, and every unanswered attempt sends its
  device further back: nothing waits behind another for ever.
- **An attempt is counted once, and a notice that fails is not an attempt.** The synchronizer records
  the outcome and then tells the device; an `EventResult` that cannot be issued (the database, the
  pool) is a WARN and the recorded outcome stands. It used to escape to the retry, which counted the
  same call to `mto-maintenance` again (two attempts, the wait doubled twice, an `ABANDONED` event
  reported as `FAILED`). The device learns the outcome when it resends the event. Whatever does escape
  the synchronizer (the outcome could not be recorded) is one unanswered attempt, in the work queue
  as in the retry (`markUnanswered`: the same backoff and the same ceiling).
- **The wait grows and ends.** After its n-th unanswered attempt an event is due again in
  `interval × 2^(n-1)`, up to `max-interval` (1, 2, 4, 8, 16, 30, 30… minutes), decided with the
  attempt count inside the writing statement (`markUnanswered`). The attempt that reaches
  `max-attempts` (30, about thirteen hours) leaves it `ABANDONED`: a WARN, the counter
  `field.event.sync{outcome="abandoned"}` and a final `EventResult{REJECTED, "SYNC_ABANDONED: …"}` to
  the device, which would otherwise wait for an outcome that never comes.
- **An abandoned event is resolved for its device**, like a rejected one: the later events of the
  device go through. Holding them for ever behind an event nobody retries any more would turn one
  lost event into the whole night of that device; and `mto-maintenance` accepts the completion of a
  task whose start never reached it, so the usual pair (start abandoned, completion behind it) still
  ends with the task completed. What is lost is that one event, and it is not silent: the row stays
  with its `last_error`, and `03-database.md` says how to queue it again by hand.
- **One retry pass at a time over all the replicas**: the pass runs under a PostgreSQL session
  advisory lock (`SessionAdvisoryLock`, a connection set aside for it, as the stock retry of
  `mto-maintenance`), and a replica that does not get it does nothing that time. A lock and not a
  batch shared out with `SKIP LOCKED`: sharing the batch between replicas is what would break the
  arrival order and "stop at the first one `mto-maintenance` does not answer". A replica that dies
  releases the lock with its session.

What a device holds above that watermark is its **backlog**. Acknowledgements and clear-of-track
are resent on the `TeamChannel`; work events (`TASK_STARTED`, `TASK_COMPLETED`) are uploaded
through `SyncBufferedEvents`, in order, and while the device has a backlog a work event on the
`TeamChannel` that leaves a gap over the watermark is answered `REJECTED` (`BACKLOG_PENDING`) and
not stored, so the server never records the end of a task before its start. The sync answers with
the counts (`SyncResult`); the `EventResult` of each event still travels on the command sequence.

## Liveness

Kept in memory, per device and per JVM (`LivenessRegistry` and `TeamLiveness`), and shared with
the other replicas over the replica bus (`RemoteDeviceStates`, `06-messaging.md`): the last
message seen, the kp, battery and signal of the last heartbeat, and whether the stream is open. A
device heartbeats every 10 s. A team is `CONNECTED` when a stream is open and the silence is under
30 s, `STALE` between 30 and 60 s with the stream open, `DISCONNECTED` otherwise
(`app.field.liveness.stale-after`, `disconnected-after`); a team with several devices shows the
best of them. Transport keepalive (`spring.grpc.server.keepalive.*`) is a different thing: it
detects a dead TCP connection (in keepalive time + timeout, 30 s by default; grpc-java allows no
keepalive time under 10 s), it does not decide liveness; a stream it closes makes its device
`DISCONNECTED` at once, like a stream closed because its token expired.

## Board (`PossessionBoard`)

A snapshot per possession, recomputed when something changes (coalesced: N heartbeats are not N
recomputes) and every `app.field.board.tick` so the liveness decays: `version` (increasing),
`ends_at`, `all_clear`, one `TeamState` per shift (`team_code`, `liveness`, `last_seen`, `kp`,
`battery_pct`, `clear_of_track`) and one `CommandState` per command that requires an
acknowledgement. A watcher only ever sees the latest version; the version is seeded with the
clock, so a restart of the replica does not make it go backwards, and it is per replica: a watcher
always talks to one. The teams and the commands are the same from any replica (the database and
the replica bus); with the bus off a replica only knows the presence of its own devices.
