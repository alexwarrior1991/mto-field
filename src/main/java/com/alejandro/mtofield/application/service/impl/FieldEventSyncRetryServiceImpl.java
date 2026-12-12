package com.alejandro.mtofield.application.service.impl;

import com.alejandro.mtofield.application.dto.SyncJob;
import com.alejandro.mtofield.application.service.FieldEventService;
import com.alejandro.mtofield.application.service.FieldEventSyncRetryService;
import com.alejandro.mtofield.application.service.FieldEventSynchronizer;
import com.alejandro.mtofield.infrastructure.persistence.repository.SessionAdvisoryLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Una pasada del reintento: los eventos de tarea vencidos, por lotes, por el mismo sincronizador que
 * la cola de trabajo. Van primero los dispositivos cuyo evento mas antiguo lleva menos intentos
 * ({@code findDueForSync}), y los de cada dispositivo en su orden.
 *
 * <p><strong>Un evento que mantenimiento no contesta retiene a su dispositivo, no a los demas.</strong>
 * Lo que queda de ese dispositivo en la pasada se salta (el orden entre el inicio y el fin de una
 * tarea se conserva para la siguiente: un evento nunca adelanta a uno anterior sin resolver de su
 * dispositivo) y la pasada sigue con los otros. Antes se paraba entera en el primero, y un solo
 * evento que mantenimiento no supiera contestar dejaba sin sincronizar a todos los equipos de la
 * noche. La pasada entera solo se para ante una caida general: el circuito abierto (ni se le
 * pregunta, y el evento no gasta un intento) o dos eventos seguidos sin respuesta, que es lo mas
 * que se le insiste a un mantenimiento que no contesta. Como lo nuevo va delante de lo que ya
 * lleva intentos, esos dos son de lo mas fresco que habia: una cabeza de eventos veteranos que
 * mantenimiento nunca contesta no gasta los dos intentos de cada pasada antes de que se alcance a
 * los eventos sanos de otros dispositivos.</p>
 *
 * <p>Un evento sin respuesta vuelve a vencer a una espera que se dobla con cada intento, hasta un
 * techo, y al agotar {@code sync-retry.max-attempts} queda ABANDONED. Abandonado esta resuelto, como
 * un REJECTED: los eventos posteriores de su dispositivo siguen su curso. Retenerlos para siempre
 * detras de uno que ya nadie va a reintentar convertiria un evento perdido en la noche entera de ese
 * dispositivo, y mantenimiento admite el fin de una tarea cuyo inicio no le llego.</p>
 *
 * <p>Con varias replicas corre una pasada a la vez: la tiene quien consigue el cerrojo de aviso de
 * sesion ({@link SessionAdvisoryLock}), y la replica que no lo consigue no hace nada esa vez. Sin
 * el, dos replicas le contaban el mismo evento a mantenimiento, cuyo {@code start} y
 * {@code complete} no son idempotentes, y una podia adelantar el fin de una tarea al inicio que la
 * otra tenia en vuelo. Un cerrojo y no un reparto con {@code SKIP LOCKED}: repartir el lote entre
 * replicas es justo lo que rompe el orden. Si la replica muere, la base suelta el cerrojo con su
 * sesion.</p>
 *
 * <p>Ademas cada evento se reclama antes de contarlo ({@code claimForRetry}, un UPDATE condicional):
 * es lo que lo separa de la cola de trabajo de su dispositivo, en esta replica o en otra, que
 * reclama el suyo con {@code claimFirstAttempt}. Si no se consigue, lo tiene o lo resolvio la cola:
 * se salta, y con el lo que quede de ese dispositivo en la pasada, para no adelantarla.</p>
 */
@Service
class FieldEventSyncRetryServiceImpl implements FieldEventSyncRetryService {

    private static final Logger LOGGER = LoggerFactory.getLogger(FieldEventSyncRetryServiceImpl.class);

    static final int BATCH_SIZE = 100;
    static final long LOCK_KEY = SessionAdvisoryLock.keyOf("mto-field.sync-retry");
    /** Sin respuesta dos veces seguidas es mantenimiento caido, no un evento que no sabe contestar: la pasada se deja. */
    static final int UNANSWERED_IN_A_ROW_TO_STOP = 2;

    private final FieldEventService events;
    private final FieldEventSynchronizer synchronizer;
    private final SessionAdvisoryLock lock;

    FieldEventSyncRetryServiceImpl(FieldEventService events, FieldEventSynchronizer synchronizer, SessionAdvisoryLock lock) {
        this.events = events;
        this.synchronizer = synchronizer;
        this.lock = lock;
    }

    @Override
    public int retryDue() {
        int[] resolved = new int[1];
        if (!lock.runIfFree(LOCK_KEY, () -> resolved[0] = pass())) {
            LOGGER.debug("Sync retry skipped: another replica is running its pass");
        }
        return resolved[0];
    }

    private int pass() {
        int resolved = 0;
        int unansweredInARow = 0;
        // Los dispositivos de los que esta pasada ya no toca nada: lo tiene su cola de trabajo, o su
        // evento mas antiguo se quedo sin respuesta.
        Set<String> heldDevices = new HashSet<>();
        List<SyncJob> due;
        int claimed;
        do {
            due = events.dueForRetry(BATCH_SIZE);
            claimed = 0;
            for (SyncJob job : due) {
                String deviceId = job.context().deviceId();
                if (heldDevices.contains(deviceId)) {
                    continue;
                }
                if (!events.claimForRetry(job.eventId())) {
                    heldDevices.add(deviceId);
                    continue;
                }
                claimed++;
                FieldEventSynchronizer.Outcome outcome = process(job);
                switch (outcome) {
                    case SYNCED, REJECTED -> {
                        resolved++;
                        unansweredInARow = 0;
                    }
                    case FAILED -> {
                        heldDevices.add(deviceId);
                        unansweredInARow++;
                    }
                    // Abandonado esta resuelto para su dispositivo (lo que sigue de el puede pasar), pero
                    // mantenimiento tampoco lo contesto: cuenta para la caida general.
                    case ABANDONED -> unansweredInARow++;
                    case DEFERRED, PENDING -> {
                        LOGGER.info("Retry stopped at event {} of device {} ({}); {} resolved in this pass", job.eventId(), deviceId, outcome,
                                resolved);
                        return resolved;
                    }
                }
                if (unansweredInARow >= UNANSWERED_IN_A_ROW_TO_STOP) {
                    LOGGER.info("Retry stopped at event {} of device {}: {} events in a row without an answer from mto-maintenance; {} resolved "
                            + "in this pass", job.eventId(), deviceId, unansweredInARow, resolved);
                    return resolved;
                }
            }
            // Un lote lleno del que no se pudo reclamar nada no se vuelve a leer: seria girar en vacio.
        } while (due.size() == BATCH_SIZE && claimed > 0);
        return resolved;
    }

    /**
     * El sincronizador apunta el resultado y no lanza por no poder avisar al dispositivo; lo que aun asi
     * se escape es que el resultado no se pudo apuntar (la base caida) o un fallo que nadie esperaba:
     * cuenta como un intento sin respuesta de ese evento, con su espera creciente y su tope, una vez.
     */
    private FieldEventSynchronizer.Outcome process(SyncJob job) {
        try {
            return synchronizer.process(job);
        } catch (RuntimeException failure) {
            LOGGER.warn("Retry of event {} of device {} failed: {}", job.eventId(), job.context().deviceId(), failure.toString());
            return events.markUnanswered(job.eventId(), failure.toString())
                    ? FieldEventSynchronizer.Outcome.ABANDONED
                    : FieldEventSynchronizer.Outcome.FAILED;
        }
    }
}
