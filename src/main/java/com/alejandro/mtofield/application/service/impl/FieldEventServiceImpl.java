package com.alejandro.mtofield.application.service.impl;

import com.alejandro.mtofield.application.dto.CommandDraft;
import com.alejandro.mtofield.application.dto.EventContext;
import com.alejandro.mtofield.application.dto.StoredEvent;
import com.alejandro.mtofield.application.dto.SyncJob;
import com.alejandro.mtofield.application.dto.DevicePrincipal;
import com.alejandro.mtofield.application.mapper.ProtoJson;
import com.alejandro.mtofield.application.service.DomainEventPublisher;
import com.alejandro.mtofield.application.service.FieldCommandService;
import com.alejandro.mtofield.application.service.FieldEventService;
import com.alejandro.mtofield.application.service.FieldEventSynchronizer;
import com.alejandro.mtofield.configuration.AuditActorResolver;
import com.alejandro.mtofield.configuration.maintenance.MaintenanceProperties;
import com.alejandro.mtofield.configuration.metrics.FieldMetrics;
import com.alejandro.mtofield.grpc.v1.CommandAck;
import com.alejandro.mtofield.grpc.v1.EventResult;
import com.alejandro.mtofield.grpc.v1.TeamMessage;
import com.alejandro.mtofield.infrastructure.messaging.outbox.MessagingCorrelation;
import com.alejandro.mtofield.infrastructure.persistence.entity.CommandAckRecord;
import com.alejandro.mtofield.infrastructure.persistence.entity.FieldCommandRecord;
import com.alejandro.mtofield.infrastructure.persistence.entity.Possession;
import com.alejandro.mtofield.infrastructure.persistence.entity.PossessionShift;
import com.alejandro.mtofield.infrastructure.persistence.entity.FieldEventKind;
import com.alejandro.mtofield.infrastructure.persistence.entity.FieldEventRecord;
import com.alejandro.mtofield.infrastructure.persistence.entity.FieldEventSyncStatus;
import com.alejandro.mtofield.infrastructure.persistence.repository.CommandAckRepository;
import com.alejandro.mtofield.infrastructure.persistence.repository.FieldCommandRepository;
import com.alejandro.mtofield.infrastructure.persistence.repository.FieldEventRepository;
import com.alejandro.mtofield.infrastructure.persistence.repository.PossessionRepository;
import com.alejandro.mtofield.infrastructure.persistence.repository.PossessionShiftRepository;
import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.domain.Limit;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Cada evento empieza por {@code insert ... on conflict (device_id, sequence) do nothing}. Lo que
 * se aplica despues (el acuse, la salida de via) es a su vez idempotente en la base, asi que un
 * reenvio recorre el mismo camino, no escribe nada nuevo y recibe la misma respuesta. El
 * {@code EventResult} se emite con {@link FieldCommandService#issue} dentro de la misma
 * transaccion: nunca se contesta algo que no quede escrito.
 */
@Service
@RequiredArgsConstructor
class FieldEventServiceImpl implements FieldEventService {

    private static final Logger LOGGER = LoggerFactory.getLogger(FieldEventServiceImpl.class);

    static final String UNKNOWN_COMMAND = "unknown command";
    static final String COMMAND_WITHOUT_ACK = "command does not require an acknowledgement";
    static final String SEQUENCE_REQUIRED = "sequence must be greater than 0";

    private final FieldEventRepository eventRepository;
    private final FieldCommandRepository commandRepository;
    private final CommandAckRepository ackRepository;
    private final PossessionShiftRepository shiftRepository;
    private final PossessionRepository possessionRepository;
    private final FieldCommandService commands;
    private final DomainEventPublisher domainEvents;
    private final Clock clock;
    private final FieldMetrics metrics;
    private final MaintenanceProperties maintenance;

    @Override
    @Transactional
    public StoredEvent recordAck(EventContext context) {
        if (context.sequence() <= 0) {
            answer(context, EventResult.Outcome.REJECTED, SEQUENCE_REQUIRED);
            return StoredEvent.rejected();
        }
        StoredEvent stored = store(context, FieldEventKind.COMMAND_ACK, FieldEventSyncStatus.NOT_REQUIRED, null);
        CommandAck ack = context.message().getCommandAck();
        Optional<FieldCommandRecord> command = parseUuid(ack.getCommandId()).flatMap(commandRepository::findById)
                .filter(record -> record.getPossessionId().equals(context.possessionId()));
        if (command.isEmpty()) {
            answer(context, EventResult.Outcome.REJECTED, UNKNOWN_COMMAND);
            return stored;
        }
        if (!command.get().isRequiresAck()) {
            answer(context, EventResult.Outcome.REJECTED, COMMAND_WITHOUT_ACK);
            return stored;
        }
        int inserted = ackRepository.insertIfMissing(command.get().getId(), context.shiftId(), context.deviceId(),
                context.principal().username(), ack.getAccepted(), ack.getReason().isBlank() ? null : ack.getReason());
        if (inserted == 1) {
            Instant ackedAt = clock.instant();
            metrics.recordAckTime(Duration.between(command.get().getIssuedAt(), ackedAt));
            LOGGER.info("Command {} #{} acknowledged by shift {} from device {} ({})", command.get().getId(), command.get().getSequence(),
                    context.shiftId(), context.deviceId(), ack.getAccepted() ? "accepted" : "not accepted: " + ack.getReason());
            publishAcknowledged(context, command.get(), ack, ackedAt);
        }
        answer(context, EventResult.Outcome.APPLIED, null);
        return stored;
    }

    /**
     * El primer acuse de un equipo se cuenta fuera, con los equipos que faltan por acusar. Antes de
     * contarlos se bloquea la fila de la posesion (la misma que toma el contador de ordenes al
     * contestar con el EventResult): dos acuses a la vez, cada uno en su transaccion, se verian solo
     * a si mismos y ninguno de los dos contaria el ultimo.
     */
    private void publishAcknowledged(EventContext context, FieldCommandRecord command, CommandAck ack, Instant ackedAt) {
        possessionRepository.findWithLockById(context.possessionId()).ifPresent(possession ->
                shiftRepository.findByPossession_IdAndShiftId(context.possessionId(), context.shiftId()).ifPresent(shift -> {
            List<UUID> acknowledged = ackRepository.findByCommandId(command.getId()).stream().map(CommandAckRecord::getShiftId).toList();
            List<String> pendingTeams = shiftRepository.findByPossession_IdOrderByTeamCodeAsc(context.possessionId()).stream()
                    .filter(PossessionShift::isOpen)
                    .filter(candidate -> !acknowledged.contains(candidate.getShiftId()))
                    .map(PossessionShift::getTeamCode)
                    .toList();
            MessagingCorrelation.with(possession.getCode(), () -> domainEvents.publish(FieldEvents.evacuationAcknowledged(possession,
                    command.getId(), command.getSequence(), shift, context.deviceId(), context.principal().username(), ack.getAccepted(),
                    ack.getReason().isBlank() ? null : ack.getReason(), ackedAt, pendingTeams)));
        }));
    }

    @Override
    @Transactional
    public StoredEvent recordClearOfTrack(EventContext context) {
        if (context.sequence() <= 0) {
            answer(context, EventResult.Outcome.REJECTED, SEQUENCE_REQUIRED);
            return StoredEvent.rejected();
        }
        StoredEvent stored = store(context, FieldEventKind.CLEAR_OF_TRACK, FieldEventSyncStatus.NOT_REQUIRED, null);
        int marked = shiftRepository.markClear(context.possessionId(), context.shiftId(), context.principal().username(), context.deviceId(),
                context.message().getClearOfTrack().getEarthingRemoved());
        if (marked == 1) {
            LOGGER.info("Shift {} is clear of track (device {}, earthing removed: {})", context.shiftId(), context.deviceId(),
                    context.message().getClearOfTrack().getEarthingRemoved());
            publishClearOfTrack(context);
        }
        answer(context, EventResult.Outcome.APPLIED, null);
        return stored;
    }

    /**
     * La salida de via de un equipo se cuenta fuera, con los equipos que siguen en la via. El mismo
     * bloqueo de la posesion que en el acuse: dos salidas a la vez no se verian la una a la otra y
     * la ultima no diria {@code allClear}.
     */
    private void publishClearOfTrack(EventContext context) {
        possessionRepository.findWithLockById(context.possessionId()).ifPresent(possession ->
                shiftRepository.findByPossession_IdAndShiftId(context.possessionId(), context.shiftId()).ifPresent(shift -> {
            List<String> pendingTeams = shiftRepository.findByPossession_IdOrderByTeamCodeAsc(context.possessionId()).stream()
                    .filter(candidate -> !candidate.isClearOfTrack() && !candidate.getShiftId().equals(context.shiftId()))
                    .map(PossessionShift::getTeamCode)
                    .toList();
            MessagingCorrelation.with(possession.getCode(), () -> domainEvents.publish(FieldEvents.clearOfTrack(possession, shift, context.deviceId(),
                    context.principal().username(), context.message().getClearOfTrack().getEarthingRemoved(), clock.instant(), pendingTeams)));
        }));
    }

    /**
     * Un evento nuevo queda PENDING y su resultado lo emite quien lo sincroniza; un reenvio
     * recibe aqui mismo el resultado que corresponde al estado guardado, y no se vuelve a encolar.
     */
    @Override
    @Transactional
    public StoredEvent recordTaskEvent(EventContext context) {
        if (context.sequence() <= 0) {
            answer(context, EventResult.Outcome.REJECTED, SEQUENCE_REQUIRED);
            return StoredEvent.rejected();
        }
        FieldEventKind kind = context.message().hasTaskStarted() ? FieldEventKind.TASK_STARTED : FieldEventKind.TASK_COMPLETED;
        // El siguiente intento queda a un intervalo: la cola de trabajo del dispositivo lo procesa
        // ahora, y el reintento programado solo lo recoge si esa cola no llego a el (la JVM murio, o
        // iba con retraso). Quien se lo cuenta a mantenimiento se lo queda antes: claimFirstAttempt
        // la cola, claimForRetry el reintento.
        StoredEvent stored = store(context, kind, FieldEventSyncStatus.PENDING, clock.instant().plus(maintenance.syncRetry().interval()));
        if (!stored.inserted()) {
            answerStored(context, stored);
        }
        return stored;
    }

    @Override
    @Transactional
    public void rejectInline(EventContext context, String reason) {
        answer(context, EventResult.Outcome.REJECTED, reason);
    }

    @Override
    @Transactional
    public boolean claimFirstAttempt(UUID eventId) {
        return eventRepository.claimFirstAttempt(eventId, leaseUntil()) == 1;
    }

    @Override
    @Transactional
    public boolean claimForRetry(UUID eventId) {
        return eventRepository.claimForRetry(eventId, clock.instant(), leaseUntil()) == 1;
    }

    /**
     * Hasta cuando es de quien se lo queda: el intervalo del reintento mas lo que puede durar un
     * intento (la llamada y, si vuelve un 409, la lectura de la tarea), para que un intento lento
     * no venza en vuelo.
     */
    private Instant leaseUntil() {
        return clock.instant().plus(maintenance.syncRetry().interval()).plus(maintenance.circuitBreaker().timeout().multipliedBy(2));
    }

    @Override
    @Transactional
    public void markSynced(UUID eventId) {
        eventRepository.markSynced(eventId);
    }

    @Override
    @Transactional
    public void markFailed(UUID eventId, String error, Instant nextAttemptAt) {
        eventRepository.markFailed(eventId, error, nextAttemptAt);
    }

    @Override
    @Transactional
    public void markRejected(UUID eventId, String reason) {
        eventRepository.markRejected(eventId, reason);
    }

    @Override
    @Transactional
    public boolean markUnanswered(UUID eventId, String error) {
        MaintenanceProperties.SyncRetry retry = maintenance.syncRetry();
        boolean abandoned = eventRepository.markUnanswered(eventId, error, clock.instant(), Math.max(retry.interval().toSeconds(), 1),
                        Math.max(retry.maxInterval().toSeconds(), 1), retry.maxAttempts())
                .map(FieldEventSyncStatus.ABANDONED.name()::equals)
                .orElse(false);
        if (abandoned) {
            LOGGER.warn("Event {} abandoned: mto-maintenance did not answer any of its {} attempts (last error: {}). It is not retried again; "
                    + "docs/03-database.md says how to requeue it by hand", eventId, retry.maxAttempts(), error);
        }
        return abandoned;
    }

    @Override
    @Transactional
    public void deferRetry(UUID eventId, String error) {
        eventRepository.deferRetry(eventId, error, clock.instant().plus(maintenance.syncRetry().interval()));
    }

    @Override
    @Transactional(readOnly = true)
    public long contiguousWatermark(String deviceId) {
        return eventRepository.contiguousWatermark(deviceId);
    }

    @Override
    @Transactional(readOnly = true)
    public long contiguousWatermark(String deviceId, long floor) {
        return eventRepository.contiguousWatermarkFrom(deviceId, Math.max(floor, 0));
    }

    @Override
    @Transactional(readOnly = true)
    public List<SyncJob> dueForRetry(int limit) {
        return eventRepository.findDueForSync(clock.instant(), Limit.of(limit)).stream()
                .map(record -> new SyncJob(record.getId(), new EventContext(record.getPossessionId(), record.getShiftId(), record.getDeviceId(),
                        new DevicePrincipal(record.getReportedBy(), null), ProtoJson.parse(record.getPayload(), TeamMessage.newBuilder()).build()), true))
                .toList();
    }

    private StoredEvent store(EventContext context, FieldEventKind kind, FieldEventSyncStatus status, Instant nextAttemptAt) {
        TeamMessage message = context.message();
        UUID id = UUID.randomUUID();
        Instant occurredAt = message.hasOccurredAt()
                ? Instant.ofEpochSecond(message.getOccurredAt().getSeconds(), message.getOccurredAt().getNanos())
                : clock.instant();
        int inserted = eventRepository.insertIfMissing(id, context.deviceId(), context.sequence(), context.possessionId(), context.shiftId(),
                kind.name(), occurredAt, context.principal().username(), ProtoJson.print(message), status.name(), nextAttemptAt);
        if (inserted == 1) {
            return new StoredEvent(id, true, status);
        }
        FieldEventRecord existing = eventRepository.findByDeviceIdAndSequence(context.deviceId(), context.sequence())
                .orElseThrow(() -> new IllegalStateException("Event " + context.deviceId() + "/" + context.sequence() + " neither inserted nor found"));
        LOGGER.debug("Event {}/{} ({}) already stored as {}: resend", context.deviceId(), context.sequence(), kind, existing.getSyncStatus());
        return new StoredEvent(existing.getId(), false, existing.getSyncStatus());
    }

    /** El resultado que corresponde a un evento de tarea ya guardado, segun como quedo su sincronizacion. */
    private void answerStored(EventContext context, StoredEvent stored) {
        switch (stored.status()) {
            case SYNCED, NOT_REQUIRED -> answer(context, EventResult.Outcome.APPLIED, null);
            case REJECTED -> answer(context, EventResult.Outcome.REJECTED, eventRepository.findById(stored.id())
                    .map(FieldEventRecord::getLastError).orElse(null));
            case ABANDONED -> answer(context, EventResult.Outcome.REJECTED, FieldEventSynchronizer.SYNC_ABANDONED);
            case PENDING, FAILED -> answer(context, EventResult.Outcome.PENDING_SYNC, null);
        }
    }

    private void answer(EventContext context, EventResult.Outcome outcome, String reason) {
        commands.issue(context.possessionId(), CommandDraft.eventResult(context.shiftId(), context.sequence(), outcome, reason),
                AuditActorResolver.SYSTEM_ACTOR);
    }

    private static Optional<UUID> parseUuid(String value) {
        try {
            return Optional.of(UUID.fromString(value));
        } catch (IllegalArgumentException invalid) {
            return Optional.empty();
        }
    }
}
