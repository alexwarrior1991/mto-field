package com.alejandro.mtofield.infrastructure.persistence.repository;

import com.alejandro.mtofield.infrastructure.persistence.entity.FieldEventRecord;
import org.springframework.data.domain.Limit;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Los eventos subidos por los dispositivos: inserciones idempotentes y actualizaciones
 * condicionales de su estado de sincronizacion, todo nativo y decidido en la base.
 */
public interface FieldEventRepository extends JpaRepository<FieldEventRecord, UUID> {

    /**
     * Guarda el evento si es la primera vez que llega ese {@code (device_id, sequence)}; un reenvio
     * tras reconectar devuelve 0 y no aplica nada dos veces.
     */
    @Modifying
    @Query(value = """
            insert into field_event (
                id, device_id, sequence, possession_id, shift_id, kind, occurred_at, received_at, reported_by,
                payload, sync_status, sync_attempts, next_attempt_at, created_at, updated_at, created_by, updated_by
            ) values (
                :id, :deviceId, :sequence, :possessionId, :shiftId, cast(:kind as field_event_kind), :occurredAt, now(), :reportedBy,
                cast(:payload as json), cast(:syncStatus as field_event_sync_status), 0, :nextAttemptAt, now(), now(), :reportedBy, :reportedBy
            ) on conflict (device_id, sequence) do nothing
            """, nativeQuery = true)
    int insertIfMissing(@Param("id") UUID id,
                        @Param("deviceId") String deviceId,
                        @Param("sequence") long sequence,
                        @Param("possessionId") UUID possessionId,
                        @Param("shiftId") UUID shiftId,
                        @Param("kind") String kind,
                        @Param("occurredAt") Instant occurredAt,
                        @Param("reportedBy") String reportedBy,
                        @Param("payload") String payload,
                        @Param("syncStatus") String syncStatus,
                        @Param("nextAttemptAt") Instant nextAttemptAt);

    Optional<FieldEventRecord> findByDeviceIdAndSequence(String deviceId, long sequence);

    /**
     * La marca de agua CONTIGUA de un dispositivo: el mayor N tal que todo 1..N esta guardado. Con
     * dos streams en paralelo los eventos pueden llegar intercalados, y el maximo a secas diria que
     * un hueco ya esta aplicado.
     *
     * <p>Recorre todo lo que el dispositivo ha subido en su vida (la secuencia es del dispositivo, no
     * de la posesion): es la del {@code Join} y la del cierre de una subida, una vez por llamada. Lo
     * que se pregunta por cada evento es {@link #contiguousWatermarkFrom}.
     */
    default long contiguousWatermark(String deviceId) {
        return contiguousWatermarkFrom(deviceId, 0);
    }

    /**
     * La misma marca, contada desde un suelo: una marca contigua que este dispositivo ya tuvo. Solo
     * lee lo que hay por encima de el, asi que su coste es lo subido desde entonces y no la vida
     * entera del dispositivo. Es correcta con cualquier suelo que haya sido verdad alguna vez, lo
     * calculara quien lo calculara: la marca solo sube ({@code field_event} no se borra ni cambia de
     * secuencia), todo lo que queda por debajo del suelo sigue guardado, y lo que entra despues por
     * otro stream, por {@code SyncBufferedEvents} o por otra replica queda por encima y se cuenta. Un
     * reenvio por debajo del suelo no inserta nada ({@code on conflict do nothing}) y no la mueve; un
     * hueco por encima la para donde estaba. Con suelo 0 es la consulta de siempre
     * ({@code chk_field_event_sequence_positive}: no hay secuencia menor que 1).
     */
    @Query(value = """
            select coalesce(max(sequence), :floor)
              from (select sequence, row_number() over (order by sequence) as rn
                      from field_event
                     where device_id = :deviceId
                       and sequence > :floor) numbered
             where sequence = :floor + rn
            """, nativeQuery = true)
    long contiguousWatermarkFrom(@Param("deviceId") String deviceId, @Param("floor") long floor);

    @Modifying
    @Query(value = """
            update field_event
               set sync_status = 'SYNCED',
                   synced_at = now(),
                   last_error = null,
                   next_attempt_at = null,
                   updated_at = now()
             where id = :id
               and sync_status in ('PENDING', 'FAILED')
            """, nativeQuery = true)
    int markSynced(@Param("id") UUID id);

    @Modifying
    @Query(value = """
            update field_event
               set sync_status = 'REJECTED',
                   sync_attempts = sync_attempts + 1,
                   last_error = :reason,
                   next_attempt_at = null,
                   updated_at = now()
             where id = :id
               and sync_status in ('PENDING', 'FAILED')
            """, nativeQuery = true)
    int markRejected(@Param("id") UUID id, @Param("reason") String reason);

    /**
     * Un intento que mto-maintenance no contesto, decidido en la propia sentencia: cuenta el intento y,
     * si con el llega al tope, el evento queda ABANDONED (terminal, sin siguiente intento); si no,
     * FAILED con el siguiente intento a su espera, que se dobla con cada intento ({@code baseSeconds} tras
     * el primero) hasta {@code maxSeconds}. Devuelve como quedo, o vacio si ya no estaba pendiente.
     */
    @Query(value = """
            update field_event
               set sync_status = cast(case when sync_attempts + 1 >= :maxAttempts then 'ABANDONED' else 'FAILED' end as field_event_sync_status),
                   sync_attempts = sync_attempts + 1,
                   last_error = :error,
                   next_attempt_at = case when sync_attempts + 1 >= :maxAttempts then null
                                          else cast(:now as timestamptz)
                                               + least(cast(:maxSeconds as double precision),
                                                       cast(:baseSeconds as double precision) * power(2, least(sync_attempts, 40)))
                                                 * interval '1 second'
                                     end,
                   updated_at = now()
             where id = :id
               and sync_status in ('PENDING', 'FAILED')
            returning cast(sync_status as text)
            """, nativeQuery = true)
    Optional<String> markUnanswered(@Param("id") UUID id, @Param("error") String error, @Param("now") Instant now,
                                    @Param("baseSeconds") long baseSeconds, @Param("maxSeconds") long maxSeconds,
                                    @Param("maxAttempts") int maxAttempts);

    /**
     * El circuito estaba abierto y la llamada no salio: el evento queda FAILED (del reintento) para la
     * pasada siguiente, <strong>sin contar un intento</strong>, porque a mto-maintenance no se le pregunto.
     */
    @Modifying
    @Query(value = """
            update field_event
               set sync_status = 'FAILED',
                   last_error = :error,
                   next_attempt_at = :nextAttemptAt,
                   updated_at = now()
             where id = :id
               and sync_status in ('PENDING', 'FAILED')
            """, nativeQuery = true)
    int deferRetry(@Param("id") UUID id, @Param("error") String error, @Param("nextAttemptAt") Instant nextAttemptAt);

    /**
     * La cola de trabajo del dispositivo se queda el evento para su primer intento: solo si sigue
     * PENDING (el reintento no se lo ha quedado ya), y le alarga el plazo para que el reintento no
     * lo recoja mientras esta en vuelo. El recuento de filas es la respuesta.
     */
    @Modifying
    @Query(value = """
            update field_event
               set next_attempt_at = :leaseUntil,
                   updated_at = now()
             where id = :id
               and sync_status = 'PENDING'
            """, nativeQuery = true)
    int claimFirstAttempt(@Param("id") UUID id, @Param("leaseUntil") Instant leaseUntil);

    /**
     * El reintento se queda un evento vencido: lo deja FAILED (un PENDING vencido es de una cola de
     * trabajo que no llego a el, y con esto deja de ser suyo) y le alarga el plazo, de modo que si
     * la replica muere a medias el evento vuelve a vencer solo. Cero filas: otro lo resolvio o lo
     * tiene en vuelo.
     */
    @Modifying
    @Query(value = """
            update field_event
               set sync_status = 'FAILED',
                   next_attempt_at = :leaseUntil,
                   updated_at = now()
             where id = :id
               and sync_status in ('PENDING', 'FAILED')
               and next_attempt_at <= :now
            """, nativeQuery = true)
    int claimForRetry(@Param("id") UUID id, @Param("now") Instant now, @Param("leaseUntil") Instant leaseUntil);

    /**
     * Lo que toca reintentar contra mto-maintenance: los vencidos, salvo los de un dispositivo que
     * tiene delante (una secuencia menor) otro evento sin resolver que aun no ha vencido: lo tiene en
     * vuelo su cola de trabajo, o espera su siguiente intento, y adelantarlo seria contar el fin de
     * una tarea antes que su inicio.
     *
     * <p><strong>Primero los dispositivos cuya cabecera lleva menos intentos</strong>, y dentro de
     * cada tramo, por orden de llegada. La cabecera de un dispositivo es su evento sin resolver mas
     * antiguo (el de menor secuencia), que por la condicion de arriba esta vencido y sale en esta
     * misma lista. La pasada se deja a los dos eventos seguidos sin respuesta: por orden de llegada a
     * secas, una cabeza de eventos que mantenimiento nunca contesta (los que vencen a la vez con el
     * techo de la espera) gastaba esos dos intentos en cada pasada y los eventos sanos de otros
     * dispositivos, llegados despues, no se alcanzaban nunca. Asi lo nuevo va delante de los
     * veteranos de la espera, y cada intento sin respuesta manda a su dispositivo mas atras: nadie
     * espera detras de otro para siempre. Todos los eventos de un dispositivo comparten la clave (es
     * la de su cabecera), asi que su orden entre si no cambia; entre dispositivos el orden no importa.</p>
     */
    @Query(value = """
            select e.*
              from field_event e
              join lateral (select head.sync_attempts
                              from field_event head
                             where head.device_id = e.device_id
                               and head.sync_status in ('PENDING', 'FAILED')
                             order by head.sequence
                             limit 1) head on true
             where e.sync_status in ('PENDING', 'FAILED')
               and e.next_attempt_at <= :now
               and not exists (select 1
                                 from field_event earlier
                                where earlier.device_id = e.device_id
                                  and earlier.sequence < e.sequence
                                  and earlier.sync_status in ('PENDING', 'FAILED')
                                  and earlier.next_attempt_at > :now)
             order by head.sync_attempts asc, e.received_at asc, e.sequence asc
            """, nativeQuery = true)
    List<FieldEventRecord> findDueForSync(@Param("now") Instant now, Limit limit);
}
