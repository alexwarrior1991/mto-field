package com.alejandro.mtofield.application.service;

import com.alejandro.mtofield.application.dto.SyncJob;

/**
 * Lo que se hace con un evento de tarea ya persistido, fuera del hilo del stream: contarselo a
 * mto-maintenance ({@code MaintenanceEventSynchronizer}) o, con el cliente apagado, contestar que
 * queda pendiente ({@code PendingSyncEventSynchronizer}). Nunca lanza: el resultado dice como quedo.
 */
public interface FieldEventSynchronizer {

    /**
     * El motivo del {@code EventResult{REJECTED}} de un evento abandonado: es definitivo para el
     * dispositivo (no llegara otro resultado), pero no lo dijo mto-maintenance.
     */
    String SYNC_ABANDONED = "SYNC_ABANDONED: mto-maintenance did not answer and the event is no longer retried";

    enum Outcome {
        /** mto-maintenance lo tiene (o ya lo tenia): el evento queda SYNCED y el dispositivo recibe APPLIED. */
        SYNCED,
        /** mto-maintenance dijo que no: REJECTED, con el motivo, y no se reintenta. */
        REJECTED,
        /** mto-maintenance no contesto: FAILED hasta el siguiente reintento, a una espera que crece con cada intento. */
        FAILED,
        /**
         * mto-maintenance no contesto y era el ultimo intento: ABANDONED, no se reintenta, y el
         * dispositivo recibe REJECTED con {@code SYNC_ABANDONED}.
         */
        ABANDONED,
        /** El circuito esta abierto: no se le pregunto. FAILED para la pasada siguiente, sin contar un intento. */
        DEFERRED,
        /** Sin cliente: queda PENDING y el dispositivo recibe PENDING_SYNC. */
        PENDING
    }

    Outcome process(SyncJob job);
}
