# 03 · Database

PostgreSQL, Flyway migrations in `src/main/resources/db/migration`, Hibernate `ddl-auto: validate`.
All tables have `id uuid` (`gen_random_uuid()`), `created_at`/`updated_at timestamptz` and
`created_by`/`updated_by varchar(100)` (default `'system'`), except `outbox_message` (`V2`) and
`device_binding` (`V5`), each written by one native path only. Ids of `mto-maintenance` (`shift_id`,
`order_id`, `task_id`) are `uuid` columns **without a foreign key**: they belong to another
service. The SQL is valid on PostgreSQL 16 and 17 (local and CI). There are no `_aud` tables:
no Envers (`07-auditing.md`).

## Enums (PostgreSQL types)

| Type | Values |
|---|---|
| `possession_status` | `OPEN`, `CLOSED` |
| `field_command_kind` | `WINDOW_CHANGED`, `EVACUATE_NOW`, `SUPERVISOR_MESSAGE`, `EVENT_RESULT` |
| `field_event_kind` | `TASK_STARTED`, `TASK_COMPLETED`, `COMMAND_ACK`, `CLEAR_OF_TRACK` |
| `field_event_sync_status` | `NOT_REQUIRED`, `PENDING`, `SYNCED`, `FAILED`, `REJECTED`, `ABANDONED` (`V6`) |

Values match the Java enums one to one; adding a value is a migration
(`ALTER TYPE … ADD VALUE`).

## Sequences

`possession_code_seq` (`PO-000001`): six digits, no yearly reset, because a code is cited months
later and must stay unique.

## Tables (`V1`)

### `possession`

| Column | Type | Notes |
|---|---|---|
| `code` | `varchar(16)` | `uq_possession_code` |
| `status` | `possession_status` | default `OPEN` |
| `shift_date` | `date` | |
| `ends_at` | `timestamptz` | the possession window |
| `opened_at`, `opened_by` | `timestamptz` (default `now()`), `varchar(100)` | |
| `closed_at`, `closed_by` | nullable | |
| `forced` | `boolean` | default `false` |
| `close_reason` | `text` | nullable |
| `next_command_seq` | `bigint` | default `0`; the counter of the downstream sequence |

Constraints: `chk_possession_closed_fields` (`OPEN` ⇔ `closed_at`/`closed_by` null, `CLOSED` ⇔ both
set), `chk_possession_forced_has_reason` (`forced` ⇒ `close_reason`),
`chk_possession_next_command_seq_non_negative`. Index `(status, shift_date)`.

`next_command_seq` is a column and **not a PostgreSQL sequence, on purpose**: `update … returning`
holds the row lock until commit, so numbers are confirmed in order and without holes (a rollback
undoes the increment). With a sequence, two concurrent issues could make `11` visible before `10`,
and a device resuming at `11` would skip `10` for ever.

### `possession_shift`

| Column | Type | Notes |
|---|---|---|
| `possession_id` | `uuid` | FK `possession` `on delete cascade` |
| `shift_id` | `uuid` | the `MaintenanceShift` |
| `shift_code` | `varchar(32)` | nullable snapshot |
| `team_code` | `varchar(16)` | **not null**: what the board and the acknowledgements name |
| `team_name` | `varchar(120)` | nullable |
| `planned_end` | `timestamptz` | nullable |
| `open` | `boolean` | default `true`; copy of the possession's state for the partial index, set to `false` by the closing transaction |
| `clear_of_track_at`, `clear_of_track_by`, `clear_of_track_device` | nullable | |
| `earthing_removed` | `boolean` | nullable |

Constraints: `uq_possession_shift_possession_shift (possession_id, shift_id)`;
`chk_possession_shift_clear_fields` (`clear_of_track_at` ⇒ `_by` and `_device`); the partial unique
index **`uq_possession_shift_open ON possession_shift (shift_id) WHERE open`**, which keeps a shift
out of two open possessions. Index `(shift_id)`.

### `field_command`

| Column | Type | Notes |
|---|---|---|
| `id` | `uuid` | it **is** the `FieldCommand.command_id` on the stream |
| `possession_id` | `uuid` | FK `on delete cascade` |
| `sequence` | `bigint` | `> 0` |
| `kind` | `field_command_kind` | |
| `target_shift_id` | `uuid` | nullable: `NULL` = broadcast |
| `idempotency_key` | `varchar(100)` | nullable: only the supervisor's commands |
| `requires_ack` | `boolean` | default `false` |
| `issued_at`, `issued_by` | `timestamptz` (default `now()`), `varchar(100)` | |
| `payload` | `json` | the whole `FieldCommand` as sent (`JsonFormat`); the typed columns are for querying |

Constraints: `uq_field_command_possession_sequence (possession_id, sequence)`,
`uq_field_command_idempotency_key (possession_id, idempotency_key)` (nulls do not collide: the
`EventResult`s, without a key, coexist), `chk_field_command_sequence_positive`. Indexes
`(possession_id, target_shift_id, sequence)` (the resumption query) and the partial
`(possession_id, sequence) WHERE requires_ack` (the board).

### `command_ack`

| Column | Type | Notes |
|---|---|---|
| `command_id` | `uuid` | FK `field_command` `on delete cascade` |
| `shift_id` | `uuid` | the team |
| `device_id` | `varchar(100)` | |
| `acked_by` | `varchar(100)` | the username of the token |
| `accepted` | `boolean` | |
| `reason` | `text` | nullable |
| `acked_at` | `timestamptz` | default `now()` |

Constraint: `uq_command_ack_command_shift (command_id, shift_id)`: one acknowledgement per command
and team, any device of the team counts.

### `field_event`

| Column | Type | Notes |
|---|---|---|
| `device_id` | `varchar(100)` | |
| `sequence` | `bigint` | `TeamMessage.sequence`, `> 0`; the heartbeat travels with `0` and is not stored |
| `possession_id` | `uuid` | FK `on delete cascade` |
| `shift_id` | `uuid` | |
| `kind` | `field_event_kind` | |
| `occurred_at` | `timestamptz` | the device's clock |
| `received_at` | `timestamptz` | default `now()` |
| `reported_by` | `varchar(100)` | the username of the token |
| `payload` | `json` | the whole `TeamMessage` as received |
| `sync_status` | `field_event_sync_status` | |
| `sync_attempts` | `integer` | default `0`, `>= 0` |
| `next_attempt_at`, `synced_at` | `timestamptz` | nullable |
| `last_error` | `text` | nullable |

Constraints: **`uq_field_event_device_sequence (device_id, sequence)`** (the upstream idempotency),
`chk_field_event_sequence_positive`, `chk_field_event_sync_attempts_non_negative`,
`chk_field_event_synced_at` (`SYNCED` ⇒ `synced_at`). Indexes: the partial
`(next_attempt_at) WHERE sync_status IN ('PENDING', 'FAILED')` (the retry) and
`(possession_id, received_at)`.

## `V2` · `outbox_message`

The outbox of the own events (`06-messaging.md`), the same table as in `mto-maintenance` (its
`V13`) and `mto-stock`: `id uuid`, `aggregate_type` (`possession`), `aggregate_id` (the possession
id), `event_type`, `exchange_name`, `routing_key`, `payload text` (the whole envelope as it
travels), `status varchar(30)` with a `CHECK` over `PENDING`, `IN_PROGRESS`, `PUBLISHED`, `FAILED`,
`attempts`, `max_attempts`, `sequence_number bigint` from the global `outbox_message_sequence`,
`created_at`, `next_attempt_at`, `published_at`, `last_error`, `trace_parent`, `trace_state`. Four
partial indexes: the claim (`sequence_number` while pending), the order per aggregate, the purge
(`published_at` of the published) and the failed. No audit columns and no enum type on purpose
(`07-auditing.md`).

## `V3` · `field_command.ack_watched_at`

`timestamptz`, null until the ack watchdog looks at an evacuation, with the partial index
`idx_field_command_ack_watch (issued_at) WHERE requires_ack AND ack_watched_at IS NULL`. It is
written once, with a conditional `UPDATE`, and that is what makes the unacknowledged-evacuation
event be published once however many replicas run the watchdog.

## `V4` · the crew of a shift

`possession_shift` gains `execution_package_id bigint`, `track_ids bigint[]`, `vehicle_ids uuid[]` and
`crew_usernames varchar(100)[]` (the three arrays `NOT NULL DEFAULT '{}'`), copied from the shift of
`mto-maintenance` when the possession opens and rewritten when a `Join` rereads it. Mapped as
`List<…>` with `@JdbcTypeCode(SqlTypes.ARRAY)`. Empty for the shifts of a possession opened before
and for a shift without a crew: the groups decide then.

## `V6` · `ABANDONED`

`ALTER TYPE field_event_sync_status ADD VALUE 'ABANDONED'`, and nothing else: PostgreSQL does not let a
migration use an enum value in the transaction that adds it. A task event `mto-maintenance` did not
answer in any of its `app.maintenance.sync-retry.max-attempts` attempts ends there, with
`next_attempt_at` null, its `sync_attempts` and its `last_error`; the partial retry index does not
include it. To queue one again by hand once the cause is fixed (it is retried at the next pass, behind
nothing, with all its attempts):

```sql
update field_event set sync_status = 'FAILED', sync_attempts = 0, next_attempt_at = now()
 where id = '…' and sync_status = 'ABANDONED';
```

Whether to do it is a judgement: the later events of that device were told to `mto-maintenance`
meanwhile (a start abandoned whose completion went through is reconciled as applied; a completion of a
task that was since cancelled is rejected).

## `V5` · `device_binding`

Whose a device is: the user of the first `Join` with that `device_id` (`04-grpc-api.md`, *Security*).

| Column | Type | Notes |
|---|---|---|
| `device_id` | `varchar(100)` | primary key: **one row per device**, not per device and possession |
| `username` | `varchar(100)` | the `preferred_username` of the token that bound it |
| `possession_id` | `uuid` | FK → `possession` (`ON DELETE CASCADE`): the possession it was bound in, or the one its user took it to; while it is `OPEN` the device is that user's |
| `bound_at` | `timestamptz` | default `now()`; moves when the user or the possession changes |

Index `idx_device_binding_possession (possession_id)`. The row is global because what it protects is
global: the upload sequence and its watermark are per `device_id` alone (`uq_field_event_device_sequence`)
and so is the stream registry, so a binding per possession would let the device be taken from another
possession open at the same time. It is never deleted by the application: a row whose possession is
closed is simply free, and the next `Join` overwrites it. No audit columns, like `outbox_message`:
only `DeviceBindingRepository.bind` writes it, and `username` and `bound_at` already say who and when.
Mapped read-only (`DeviceBindingRecord`, `@Immutable`).

## Native SQL the services rely on

- The device binding, one statement and the row count as the answer (1: the device is this user's;
  0: it is another user's in an open possession): `insert into device_binding … on conflict (device_id)
  do update set username = excluded.username, possession_id = excluded.possession_id, … where
  device_binding.username = excluded.username or not exists (select 1 from possession where id =
  device_binding.possession_id and status = 'OPEN')`. Two `Join`s at once collide on the primary key
  and the second evaluates the `where` on the committed row of the first.

- The downstream counter: `update possession set next_command_seq = next_command_seq + 1 where id = :pid and status = 'OPEN' returning next_command_seq` (0 rows: the possession is not open).
- The upstream idempotency: `insert into field_event … on conflict (device_id, sequence) do nothing` and `insert into command_ack … on conflict (command_id, shift_id) do nothing`, with the row count as the answer.
- The contiguous watermark of a device: the greatest `sequence` whose row number equals it
  (`{1,2,4,5}` → `2`, `{2,3}` → `0`). Whole, it reads everything the device ever uploaded (the
  sequence is the device's), so it runs once per `Join` and per upload; on every work event of a
  `TeamChannel` the same query runs with `sequence > :floor`, the last watermark that stream saw: an
  index range of what was uploaded since (100 000 events of one device: 34 ms whole, 0.05 ms from
  the floor).
- The clear-of-track: `update possession_shift set clear_of_track_at = now(), … where … and clear_of_track_at is null`.
- The resumption replay: the commands of the possession after a sequence that are broadcast or
  target the device's shift, in order, paged.
- The ack watchdog: `update field_command set ack_watched_at = :at … where id = :id and ack_watched_at is null`,
  1 row for the replica that looks first, 0 for the rest.
- The owner of a task event: `update field_event set next_attempt_at = :lease where id = :id and sync_status = 'PENDING'`
  (the work queue's first attempt) and `update field_event set sync_status = 'FAILED', next_attempt_at = :lease
  where id = :id and sync_status in ('PENDING', 'FAILED') and next_attempt_at <= :now` (the retry), 1 row for
  whoever tells `mto-maintenance`, 0 for the rest (`02-domain-model.md`).
- An unanswered attempt of a task event: one `update field_event … returning sync_status` that counts
  the attempt and either leaves it `FAILED` with `next_attempt_at = now + least(max, interval × 2^attempts)`
  or, at `max-attempts`, `ABANDONED` with no next attempt (`markUnanswered`); with the circuit open,
  `deferRetry` moves `next_attempt_at` without counting.
- The retry pass: `pg_try_advisory_lock` / `pg_advisory_unlock` on one connection set aside for the pass
  (`SessionAdvisoryLock`), so one replica runs it at a time; the key is the first 64 bits of the SHA-256 of
  `mto-field.sync-retry`.
- The outbox relay: `select … for update skip locked` to claim a batch in order per aggregate, and
  the conditional marks `PUBLISHED`/`FAILED` (`OutboxMessageRepository`).
