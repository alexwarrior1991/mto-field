package com.alejandro.mtofield.application.service;

import com.alejandro.mtofield.application.dto.EventContext;
import com.alejandro.mtofield.application.dto.StoredEvent;
import com.alejandro.mtofield.application.dto.SyncJob;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Lo que un dispositivo sube. Cada metodo es idempotente por {@code (device_id, sequence)} y
 * contesta en banda con un {@code EventResult} dirigido al turno; un rechazo nunca cierra el stream.
 */
public interface FieldEventService {

    /** Un acuse: se guarda, se aplica al equipo y se contesta APPLIED (o REJECTED si la orden no es de esta posesion). */
    StoredEvent recordAck(EventContext context);

    /** La salida de via del equipo: se guarda, se marca el turno y se contesta APPLIED. */
    StoredEvent recordClearOfTrack(EventContext context);

    /**
     * El inicio o el fin de una tarea: se guarda PENDING y se deja para la cola de trabajo del
     * dispositivo. Un reenvio recibe el resultado del estado guardado y no se vuelve a encolar.
     */
    StoredEvent recordTaskEvent(EventContext context);

    /** Un mensaje que no se puede aplicar (secuencia 0, un evento que no se admite aqui): solo el EventResult. */
    void rejectInline(EventContext context, String reason);

    /**
     * La cola de trabajo del dispositivo se queda el evento para su primer intento. {@code false}:
     * el reintento programado se lo quedo antes (la cola iba con retraso) y no hay que tocarlo.
     */
    boolean claimFirstAttempt(UUID eventId);

    /**
     * El reintento se queda un evento vencido. {@code false}: ya no esta vencido, porque otro lo
     * resolvio o lo tiene en vuelo.
     */
    boolean claimForRetry(UUID eventId);

    void markSynced(UUID eventId);

    void markRejected(UUID eventId, String reason);

    /**
     * mto-maintenance no contesto este intento. El evento queda FAILED con su siguiente intento a una
     * espera que se dobla con cada uno (hasta {@code sync-retry.max-interval}) o, si era el ultimo de
     * {@code sync-retry.max-attempts}, ABANDONED: terminal, con su WARN y su metrica.
     *
     * @return {@code true} si quedo abandonado
     */
    boolean markUnanswered(UUID eventId, String error);

    /**
     * El circuito estaba abierto y a mto-maintenance no se le llego a preguntar: FAILED para la pasada
     * siguiente, sin contar un intento.
     */
    void deferRetry(UUID eventId, String error);

    /** La marca de agua contigua del dispositivo: todo lo <= N esta guardado. */
    long contiguousWatermark(String deviceId);

    /**
     * La misma marca contada desde {@code floor}, una marca contigua que este dispositivo ya tuvo (la
     * del {@code Join} del stream, o la ultima que este metodo devolvio): solo lee lo subido por
     * encima. Un suelo que nunca fue la marca del dispositivo daria una marca falsa: quien no tenga
     * uno pregunta sin suelo.
     */
    long contiguousWatermark(String deviceId, long floor);

    /**
     * Los eventos de tarea que toca reintentar contra mto-maintenance (FAILED, o PENDING con su
     * siguiente intento vencido), con su contexto reconstruido del payload. No
     * salen los de un dispositivo que tiene delante otro evento sin resolver y sin vencer. Primero los
     * dispositivos cuyo evento mas antiguo lleva menos intentos; los de un mismo dispositivo, en su orden.
     */
    List<SyncJob> dueForRetry(int limit);
}
