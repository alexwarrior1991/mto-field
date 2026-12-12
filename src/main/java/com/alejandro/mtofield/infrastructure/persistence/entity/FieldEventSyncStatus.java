package com.alejandro.mtofield.infrastructure.persistence.entity;

/**
 * Si un evento hay que contarselo a mto-maintenance y como va. NOT_REQUIRED es lo que se aplica
 * aqui (acuses, salidas de via); el resto es el ciclo de una tarea: PENDING hasta que se intente,
 * SYNCED si mto-maintenance lo aplico, FAILED si no respondio (se reintenta), REJECTED si dijo que no,
 * ABANDONED si no respondio en ninguno de los intentos del tope (V6): terminal, como REJECTED, no se
 * reintenta y deja pasar a los eventos posteriores de su dispositivo.
 * PENDING es de la cola de trabajo de su dispositivo; FAILED, del reintento, que tambien deja asi
 * el PENDING vencido que se queda porque su cola no llego a el.
 */
public enum FieldEventSyncStatus {
    NOT_REQUIRED,
    PENDING,
    SYNCED,
    FAILED,
    REJECTED,
    ABANDONED
}
