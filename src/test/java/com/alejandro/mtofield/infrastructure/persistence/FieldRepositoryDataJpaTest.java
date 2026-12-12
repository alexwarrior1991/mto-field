package com.alejandro.mtofield.infrastructure.persistence;

import com.alejandro.mtofield.configuration.JpaAuditingConfiguration;
import com.alejandro.mtofield.infrastructure.persistence.entity.FieldCommandRecord;
import com.alejandro.mtofield.infrastructure.persistence.entity.FieldEventRecord;
import com.alejandro.mtofield.infrastructure.persistence.entity.FieldEventSyncStatus;
import com.alejandro.mtofield.infrastructure.persistence.entity.Possession;
import com.alejandro.mtofield.infrastructure.persistence.entity.PossessionShift;
import com.alejandro.mtofield.infrastructure.persistence.entity.PossessionStatus;
import com.alejandro.mtofield.infrastructure.persistence.repository.CommandAckRepository;
import com.alejandro.mtofield.infrastructure.persistence.repository.DeviceBindingRepository;
import com.alejandro.mtofield.infrastructure.persistence.repository.FieldCommandRepository;
import com.alejandro.mtofield.infrastructure.persistence.repository.FieldEventRepository;
import com.alejandro.mtofield.infrastructure.persistence.repository.PossessionRepository;
import com.alejandro.mtofield.infrastructure.persistence.repository.PossessionShiftRepository;
import com.alejandro.mtofield.infrastructure.persistence.repository.SessionAdvisoryLock;
import com.alejandro.mtofield.support.PostgreSQLTestContainer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.boot.flyway.autoconfigure.FlywayAutoConfiguration;
import org.springframework.boot.jdbc.test.autoconfigure.AutoConfigureTestDatabase;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.domain.Limit;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.LongStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Lo que solo decide el SQL de verdad: las inserciones idempotentes, la secuencia sin huecos bajo
 * contencion, la clave de idempotencia, la marca de agua contigua y el indice parcial de turno
 * abierto. Contra un PostgreSQL real con las migraciones aplicadas.
 */
@DataJpaTest
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@ImportAutoConfiguration(FlywayAutoConfiguration.class)
@Import({JpaAuditingConfiguration.class, SessionAdvisoryLock.class})
class FieldRepositoryDataJpaTest extends PostgreSQLTestContainer {

    @DynamicPropertySource
    static void postgreSQLProperties(DynamicPropertyRegistry registry) {
        registerPostgreSQLProperties(registry);
    }

    @Autowired
    private PossessionRepository possessions;

    @Autowired
    private PossessionShiftRepository possessionShifts;

    @Autowired
    private FieldCommandRepository commands;

    @Autowired
    private CommandAckRepository acks;

    @Autowired
    private FieldEventRepository events;

    @Autowired
    private DeviceBindingRepository deviceBindings;

    @Autowired
    private SessionAdvisoryLock sessionLock;

    @Autowired
    private PlatformTransactionManager transactionManager;

    @Autowired
    private jakarta.persistence.EntityManager entityManager;

    @Nested
    @DisplayName("Eventos subidos")
    class UploadedEvents {

        @Test
        void aRepeatedDeviceSequenceIsInsertedOnlyOnce() {
            Possession possession = possessions.saveAndFlush(possession());
            UUID shiftId = UUID.randomUUID();

            assertThat(insertEvent(possession, shiftId, "dev-1", 1)).isEqualTo(1);
            assertThat(insertEvent(possession, shiftId, "dev-1", 1)).isEqualTo(0);
            assertThat(insertEvent(possession, shiftId, "dev-1", 2)).isEqualTo(1);
            assertThat(insertEvent(possession, shiftId, "dev-2", 1)).isEqualTo(1);
        }

        @Test
        void theDatabaseRefusesASequenceOfZero() {
            Possession possession = possessions.saveAndFlush(possession());

            assertThatThrownBy(() -> insertEvent(possession, UUID.randomUUID(), "dev-1", 0))
                    .isInstanceOf(DataIntegrityViolationException.class);
        }

        @Test
        void theWatermarkIsTheContiguousMaximumNotTheMaximum() {
            Possession possession = possessions.saveAndFlush(possession());
            UUID shiftId = UUID.randomUUID();

            assertThat(events.contiguousWatermark("empty")).isZero();

            for (long sequence : new long[] {1, 2, 3}) {
                insertEvent(possession, shiftId, "contiguous", sequence);
            }
            assertThat(events.contiguousWatermark("contiguous")).isEqualTo(3);

            for (long sequence : new long[] {1, 2, 4, 5}) {
                insertEvent(possession, shiftId, "gap", sequence);
            }
            assertThat(events.contiguousWatermark("gap")).isEqualTo(2);

            for (long sequence : new long[] {2, 3}) {
                insertEvent(possession, shiftId, "late-start", sequence);
            }
            assertThat(events.contiguousWatermark("late-start")).isZero();
        }

        /**
         * La marca contada desde un suelo (la que el stream pregunta en cada evento de trabajo) es la
         * misma que la entera, con cualquier suelo que haya sido la marca del dispositivo: lo de
         * debajo no se vuelve a contar, un hueco por encima la para, un reenvio por debajo no la mueve
         * y lo que rellena el hueco la lleva hasta el final.
         */
        @Test
        void theWatermarkCountedFromAFloorIsTheSameAsTheWholeOne() {
            Possession possession = possessions.saveAndFlush(possession());
            UUID shiftId = UUID.randomUUID();
            String device = "floor-" + UUID.randomUUID();

            assertThat(events.contiguousWatermarkFrom(device, 0)).isZero();

            for (long sequence : new long[] {1, 2, 3, 5, 6}) {
                insertEvent(possession, shiftId, device, sequence);
            }
            assertThat(events.contiguousWatermark(device)).isEqualTo(3);
            for (long floor : new long[] {0, 1, 2, 3}) {
                assertThat(events.contiguousWatermarkFrom(device, floor)).as("floor %d, a gap at #4", floor).isEqualTo(3);
            }

            assertThat(insertEvent(possession, shiftId, device, 2)).as("a resend below the floor stores nothing").isZero();
            assertThat(events.contiguousWatermarkFrom(device, 3)).isEqualTo(3);

            insertEvent(possession, shiftId, device, 4);
            assertThat(events.contiguousWatermark(device)).isEqualTo(6);
            for (long floor : new long[] {0, 3, 5, 6}) {
                assertThat(events.contiguousWatermarkFrom(device, floor)).as("floor %d, the gap filled", floor).isEqualTo(6);
            }

            insertEvent(possession, shiftId, device, 8);
            assertThat(events.contiguousWatermarkFrom(device, 6)).as("#8 leaves a gap after #6").isEqualTo(6);
            insertEvent(possession, shiftId, device, 7);
            assertThat(events.contiguousWatermarkFrom(device, 6)).isEqualTo(8);
            assertThat(events.contiguousWatermark(device)).isEqualTo(8);
        }

        @Test
        void aSyncStatusOnlyMovesForwardFromPendingOrFailed() {
            Possession possession = possessions.saveAndFlush(possession());
            UUID eventId = UUID.randomUUID();
            events.insertIfMissing(eventId, "dev-sync", 1, possession.getId(), UUID.randomUUID(), "TASK_STARTED",
                    Instant.now(), "campo.tecnico1", "{}", "PENDING", Instant.now());

            assertThat(events.deferRetry(eventId, "timeout", Instant.now())).isEqualTo(1);
            // Sin limite: la base la comparten los tests del servicio gRPC, que dejan eventos PENDING.
            assertThat(events.findDueForSync(Instant.now().plusSeconds(1), Limit.unlimited()))
                    .extracting(record -> record.getId()).contains(eventId);
            assertThat(events.markSynced(eventId)).isEqualTo(1);
            assertThat(events.findDueForSync(Instant.now().plusSeconds(1), Limit.unlimited()))
                    .extracting(record -> record.getId()).doesNotContain(eventId);
            assertThat(events.deferRetry(eventId, "again", Instant.now())).isZero();
            assertThat(events.markRejected(eventId, "no")).isZero();
        }

        /**
         * De quien es un evento de tarea lo dice la fila: PENDING es de la cola de trabajo de su
         * dispositivo, que se lo queda alargandole el plazo; vencido, se lo queda el reintento, que lo
         * deja FAILED, y entonces la cola ya no puede. Ninguno de los dos se lo queda dos veces.
         */
        @Test
        void aTaskEventIsClaimedByItsWorkQueueOrByTheRetryNeverByBoth() {
            Possession possession = possessions.saveAndFlush(possession());
            Instant now = Instant.now();
            Instant lease = now.plusSeconds(80);
            UUID queued = insertTaskEvent(possession, "dev-claim-" + UUID.randomUUID(), 1, now.plusSeconds(60));
            UUID late = insertTaskEvent(possession, "dev-claim-" + UUID.randomUUID(), 1, now.minusSeconds(1));

            assertThat(events.claimForRetry(queued, now, lease)).as("no ha vencido: es de su cola").isZero();
            assertThat(events.claimFirstAttempt(queued, lease)).isEqualTo(1);
            assertThat(events.claimForRetry(queued, now, lease)).as("en vuelo en la cola, con el plazo alargado").isZero();

            assertThat(events.claimForRetry(late, now, lease)).as("vencido: la cola no llego a el").isEqualTo(1);
            assertThat(events.claimFirstAttempt(late, lease)).as("ya es del reintento").isZero();
            assertThat(events.claimForRetry(late, now, lease)).as("y no vence hasta que pase su plazo").isZero();
            assertThat(events.claimForRetry(late, lease.plusSeconds(1), lease.plusSeconds(81)))
                    .as("la replica que se lo quedo murio: vuelve a vencer solo").isEqualTo(1);
            entityManager.clear();
            assertThat(events.findById(late)).get().satisfies(event -> {
                assertThat(event.getSyncStatus()).isEqualTo(com.alejandro.mtofield.infrastructure.persistence.entity.FieldEventSyncStatus.FAILED);
                assertThat(event.getSyncAttempts()).as("quedarselo no es un intento").isZero();
            });

            assertThat(events.markSynced(late)).isEqualTo(1);
            assertThat(events.claimForRetry(late, lease.plusSeconds(200), lease.plusSeconds(300))).as("resuelto").isZero();
        }

        /**
         * El reintento no adelanta a la cola de un dispositivo: un evento vencido no sale mientras ese
         * dispositivo tenga delante otro sin resolver que aun no ha vencido (en vuelo en su cola, o
         * esperando su siguiente intento). Lo de otro dispositivo no le afecta.
         */
        @Test
        void aDueEventBehindAnUnresolvedOneOfItsDeviceThatIsNotDueYetIsNotOffered() {
            Possession possession = possessions.saveAndFlush(possession());
            Instant now = Instant.now();
            String device = "dev-order-" + UUID.randomUUID();
            UUID inFlight = insertTaskEvent(possession, device, 1, now.plusSeconds(60));
            UUID behind = insertTaskEvent(possession, device, 2, now.minusSeconds(5));
            UUID other = insertTaskEvent(possession, "dev-order-" + UUID.randomUUID(), 1, now.minusSeconds(5));

            assertThat(events.findDueForSync(now, Limit.unlimited())).extracting(record -> record.getId())
                    .contains(other).doesNotContain(inFlight, behind);

            assertThat(events.markSynced(inFlight)).isEqualTo(1);
            assertThat(events.findDueForSync(now, Limit.unlimited())).extracting(record -> record.getId()).contains(behind, other);
        }

        /**
         * El orden de la pasada: primero los dispositivos cuyo evento sin resolver mas antiguo lleva menos
         * intentos, y los de cada dispositivo en el suyo. Un veterano de la espera (su cabecera lleva tres
         * intentos sin respuesta) llego antes que un dispositivo nuevo, y aun asi va detras, con todo lo
         * suyo: tambien su segundo evento, que no lleva ninguno. Por orden de llegada a secas, sesenta
         * veteranos que mantenimiento nunca contesta gastaban los dos intentos de cada pasada y lo nuevo
         * no se alcanzaba nunca. Quien resuelve su cabecera vuelve a contar por la siguiente.
         */
        @Test
        void theDevicesWhoseOldestUnresolvedEventHasFewerAttemptsGoFirstAndEachDeviceKeepsItsOwnOrder() {
            Possession possession = possessions.saveAndFlush(possession());
            Instant now = Instant.now();
            String veteran = "dev-veteran-" + UUID.randomUUID();
            String fresh = "dev-fresh-" + UUID.randomUUID();
            UUID veteranHead = insertTaskEvent(possession, veteran, 1, now.minusSeconds(5));
            UUID veteranNext = insertTaskEvent(possession, veteran, 2, now.minusSeconds(5));
            UUID freshHead = insertTaskEvent(possession, fresh, 1, now.minusSeconds(5));
            UUID freshNext = insertTaskEvent(possession, fresh, 2, now.minusSeconds(5));
            for (int attempt = 1; attempt <= 3; attempt++) {
                assertThat(events.markUnanswered(veteranHead, "no answer", now.minusSeconds(3600), 1, 1, 30)).contains("FAILED");
            }
            // El veterano llego una hora antes; lo nuevo, ahora, y su segundo evento un instante despues.
            arrivedAt(veteranHead, now.minusSeconds(3600));
            arrivedAt(veteranNext, now.minusSeconds(3599));
            arrivedAt(freshHead, now.minusSeconds(2));
            arrivedAt(freshNext, now.minusSeconds(1));
            entityManager.clear();
            List<UUID> mine = List.of(veteranHead, veteranNext, freshHead, freshNext);

            // Sin limite y filtrando lo propio: la base la comparten los tests del servicio gRPC.
            assertThat(events.findDueForSync(now, Limit.unlimited()).stream().map(FieldEventRecord::getId).filter(mine::contains))
                    .containsExactly(freshHead, freshNext, veteranHead, veteranNext);

            // Resuelta la cabecera del veterano, la suya es su segundo evento, sin intentos: a su sitio por llegada.
            assertThat(events.markSynced(veteranHead)).isEqualTo(1);
            entityManager.clear();
            assertThat(events.findDueForSync(now, Limit.unlimited()).stream().map(FieldEventRecord::getId).filter(mine::contains))
                    .containsExactly(veteranNext, freshHead, freshNext);
            assertThat(events.findDueForSync(now, Limit.of(1))).hasSize(1);
        }

        /**
         * Cada enumerado de Java tiene exactamente los valores de su tipo de PostgreSQL: un valor de mas en
         * Java es un insert que la base rechaza, y uno de mas en la base (una migracion sin su constante), una
         * fila que Hibernate no sabe leer. Solo los tipos del esquema de este test.
         */
        @Test
        void everyJavaEnumHasExactlyTheValuesOfItsPostgreSQLType() {
            Map<String, Class<? extends Enum<?>>> enums = Map.of(
                    "possession_status", com.alejandro.mtofield.infrastructure.persistence.entity.PossessionStatus.class,
                    "field_command_kind", com.alejandro.mtofield.infrastructure.persistence.entity.FieldCommandKind.class,
                    "field_event_kind", com.alejandro.mtofield.infrastructure.persistence.entity.FieldEventKind.class,
                    "field_event_sync_status", FieldEventSyncStatus.class);

            enums.forEach((type, javaEnum) -> {
                @SuppressWarnings("unchecked")
                List<String> labels = entityManager.createNativeQuery("""
                        select cast(e.enumlabel as text)
                          from pg_enum e
                          join pg_type t on t.oid = e.enumtypid
                          join pg_namespace n on n.oid = t.typnamespace
                         where n.nspname = current_schema()
                           and t.typname = :type
                        """).setParameter("type", type).getResultList();
                assertThat(labels).as("los valores de %s frente a %s", type, javaEnum.getSimpleName())
                        .containsExactlyInAnyOrderElementsOf(java.util.Arrays.stream(javaEnum.getEnumConstants()).map(Enum::name).toList());
            });
            @SuppressWarnings("unchecked")
            List<String> types = entityManager.createNativeQuery("""
                    select distinct cast(t.typname as text)
                      from pg_enum e
                      join pg_type t on t.oid = e.enumtypid
                      join pg_namespace n on n.oid = t.typnamespace
                     where n.nspname = current_schema()
                    """).getResultList();
            assertThat(types).as("un tipo enumerado nuevo en una migracion se compara aqui con su enumerado de Java")
                    .containsExactlyInAnyOrderElementsOf(enums.keySet());
        }

        /**
         * Un intento sin respuesta lo decide la sentencia: cuenta el intento y deja el siguiente a una espera
         * que se dobla con cada uno, hasta el techo; el que llega al tope deja el evento ABANDONED, sin
         * siguiente intento. Hasta V6 se reintentaba cada minuto para siempre. Abandonado ya no se reclama ni
         * se mueve, y deja de retener a lo que sigue de su dispositivo.
         */
        @Test
        void anUnansweredAttemptBacksOffExponentiallyUpToTheCeilingAndTheLastOneAbandonsTheEvent() {
            Possession possession = possessions.saveAndFlush(possession());
            Instant now = Instant.parse("2026-10-09T22:00:00Z");
            String device = "dev-backoff-" + UUID.randomUUID();
            UUID unanswered = insertTaskEvent(possession, device, 1, now.minusSeconds(5));
            UUID behind = insertTaskEvent(possession, device, 2, now.minusSeconds(5));
            int maxAttempts = 6;

            long[] expectedWaits = {60, 120, 240, 300, 300};
            for (int attempt = 1; attempt <= expectedWaits.length; attempt++) {
                assertThat(events.markUnanswered(unanswered, "no answer #" + attempt, now, 60, 300, maxAttempts)).contains("FAILED");
                entityManager.clear();
                FieldEventRecord failed = events.findById(unanswered).orElseThrow();
                assertThat(failed.getSyncAttempts()).isEqualTo(attempt);
                assertThat(failed.getNextAttemptAt()).as("la espera tras el intento %d", attempt).isEqualTo(now.plusSeconds(expectedWaits[attempt - 1]));
                assertThat(failed.getLastError()).isEqualTo("no answer #" + attempt);
            }
            assertThat(events.findDueForSync(now, Limit.unlimited())).extracting(FieldEventRecord::getId)
                    .as("detras de uno sin resolver que espera su intento").doesNotContain(unanswered, behind);

            assertThat(events.deferRetry(unanswered, "circuit open", now.plusSeconds(60))).isEqualTo(1);
            entityManager.clear();
            assertThat(events.findById(unanswered).orElseThrow().getSyncAttempts()).as("no preguntar no es un intento").isEqualTo(5);

            assertThat(events.markUnanswered(unanswered, "no answer, last", now, 60, 300, maxAttempts)).contains("ABANDONED");
            entityManager.clear();
            assertThat(events.findById(unanswered)).get().satisfies(abandoned -> {
                assertThat(abandoned.getSyncStatus()).isEqualTo(FieldEventSyncStatus.ABANDONED);
                assertThat(abandoned.getSyncAttempts()).isEqualTo(maxAttempts);
                assertThat(abandoned.getNextAttemptAt()).isNull();
                assertThat(abandoned.getLastError()).isEqualTo("no answer, last");
            });

            assertThat(events.markUnanswered(unanswered, "again", now, 60, 300, maxAttempts)).as("terminal").isEmpty();
            assertThat(events.claimForRetry(unanswered, now.plusSeconds(86_400), now.plusSeconds(86_500))).isZero();
            assertThat(events.deferRetry(unanswered, "again", now)).isZero();
            assertThat(events.markSynced(unanswered)).isZero();
            assertThat(events.findDueForSync(now, Limit.unlimited())).extracting(FieldEventRecord::getId)
                    .as("abandonado esta resuelto: lo que sigue de su dispositivo pasa").contains(behind).doesNotContain(unanswered);
        }
    }

    @Nested
    @DisplayName("Ordenes y acuses")
    class CommandsAndAcks {

        @Test
        void aRepeatedIdempotencyKeyIsRefusedButNullKeysCoexist() {
            Possession possession = possessions.saveAndFlush(possession());

            insertCommand(possession, 1, "evac-1");
            insertCommand(possession, 2, null);
            insertCommand(possession, 3, null);
            assertThatThrownBy(() -> insertCommand(possession, 4, "evac-1"))
                    .isInstanceOf(DataIntegrityViolationException.class);
        }

        @Test
        void theReplayReturnsBroadcastsAndTheShiftsOwnCommandsAfterTheSequenceInOrder() {
            Possession possession = possessions.saveAndFlush(possession());
            UUID mine = UUID.randomUUID();
            UUID other = UUID.randomUUID();
            insertCommand(possession, 1, null, null);
            insertCommand(possession, 2, null, mine);
            insertCommand(possession, 3, null, other);
            insertCommand(possession, 4, null, null);
            insertCommand(possession, 5, null, mine);

            List<FieldCommandRecord> replay = commands.findReplay(possession.getId(), mine, 1, Limit.of(10));

            assertThat(replay).extracting(FieldCommandRecord::getSequence).containsExactly(2L, 4L, 5L);
            assertThat(commands.findReplay(possession.getId(), mine, 1, Limit.of(2)))
                    .extracting(FieldCommandRecord::getSequence).containsExactly(2L, 4L);
            assertThat(commands.maxSequence(possession.getId())).isEqualTo(5);
            assertThat(commands.maxSequence(UUID.randomUUID())).isZero();
        }

        @Test
        void aTeamAcknowledgesACommandOnce() {
            Possession possession = possessions.saveAndFlush(possession());
            UUID commandId = insertCommand(possession, 1, "evac-1");
            UUID shiftId = UUID.randomUUID();

            assertThat(acks.insertIfMissing(commandId, shiftId, "dev-1", "campo.tecnico1", true, null)).isEqualTo(1);
            assertThat(acks.insertIfMissing(commandId, shiftId, "dev-2", "campo.tecnico2", true, null)).isZero();
            assertThat(acks.findByCommandId(commandId)).singleElement()
                    .satisfies(ack -> assertThat(ack.getDeviceId()).isEqualTo("dev-1"));
        }
    }

    @Nested
    @DisplayName("Vigilante de acuses")
    class EvacuationWatch {

        /** Solo los desalojos de posesiones abiertas, anteriores al corte y que nadie miro; la marca la gana uno. */
        @Test
        void theWatchFindsUnwatchedEvacuationsOfOpenPossessionsBeforeTheCutAndTheMarkIsWonOnce() {
            Possession open = possessions.saveAndFlush(possession());
            Possession closed = possession();
            closed.setStatus(PossessionStatus.CLOSED);
            closed.setClosedAt(Instant.now());
            closed.setClosedBy("campo.responsable");
            closed = possessions.saveAndFlush(closed);
            UUID evacuation = insertCommand(open, 1, "evac-open");
            insertCommand(closed, 1, "evac-closed");
            UUID message = UUID.randomUUID();
            commands.insert(message, open.getId(), 2, "SUPERVISOR_MESSAGE", null, "msg-1", false, Instant.now(), "campo.responsable",
                    "{\"commandId\":\"" + message + "\"}");
            Instant cut = Instant.now().plusSeconds(5);

            assertThat(commands.findEvacuationsToWatch(cut, Limit.of(10))).extracting(FieldCommandRecord::getId).containsExactly(evacuation);
            assertThat(commands.findEvacuationsToWatch(Instant.now().minusSeconds(3600), Limit.of(10))).as("todavia no vencido").isEmpty();

            assertThat(commands.markAckWatched(evacuation, Instant.now())).isEqualTo(1);
            assertThat(commands.markAckWatched(evacuation, Instant.now())).as("la segunda replica, o la segunda pasada, no la gana").isZero();
            assertThat(commands.findEvacuationsToWatch(cut, Limit.of(10))).isEmpty();
        }
    }

    @Nested
    @DisplayName("Posesion y turnos")
    class PossessionAndShifts {

        @Test
        void aShiftCannotBeInTwoOpenPossessionsUntilTheFirstCloses() {
            UUID shiftId = UUID.randomUUID();
            Possession first = possession();
            first.addShift(shift(shiftId, "T-1"));
            possessions.saveAndFlush(first);

            Possession second = possession();
            second.addShift(shift(shiftId, "T-1"));
            assertThatThrownBy(() -> possessions.saveAndFlush(second))
                    .isInstanceOf(DataIntegrityViolationException.class);
        }

        @Test
        void closingTheShiftsFreesTheShiftAndEndsItsMembership() {
            UUID shiftId = UUID.randomUUID();
            Possession first = possession();
            first.addShift(shift(shiftId, "T-1"));
            possessions.saveAndFlush(first);
            assertThat(possessionShifts.findOpenMembership(shiftId)).isPresent()
                    .get().satisfies(membership -> {
                        assertThat(membership.getPossessionId()).isEqualTo(first.getId());
                        assertThat(membership.getTeamCode()).isEqualTo("T-1");
                    });

            assertThat(possessionShifts.closeAll(first.getId(), "campo.responsable")).isEqualTo(1);
            assertThat(possessionShifts.existsByShiftIdAndOpenTrue(shiftId)).isFalse();

            Possession second = possession();
            second.addShift(shift(shiftId, "T-1"));
            possessions.saveAndFlush(second);
            assertThat(possessionShifts.findOpenMembership(shiftId)).isPresent()
                    .get().satisfies(membership -> assertThat(membership.getPossessionId()).isEqualTo(second.getId()));
        }

        /** Los arrays de V4 (vias, vehiculos y dotacion) van y vuelven, y el Join los lee con la posesion. */
        @Test
        void theCrewTheVehiclesAndTheTracksOfAShiftAreKeptAsArrays() {
            UUID shiftId = UUID.randomUUID();
            UUID vehicle = UUID.randomUUID();
            Possession possession = possession();
            PossessionShift shift = shift(shiftId, "T-1");
            shift.takeCrewOf(List.of("Equipo.Jefe", "equipo.operario"), List.of(vehicle), List.of(7L, 8L), 6L);
            possession.addShift(shift);
            possessions.saveAndFlush(possession);
            entityManager.clear();

            PossessionShift read = possessionShifts.findOpenShift(shiftId, PossessionStatus.OPEN).orElseThrow();
            assertThat(read.getCrewUsernames()).containsExactly("equipo.jefe", "equipo.operario");
            assertThat(read.getVehicleIds()).containsExactly(vehicle);
            assertThat(read.getTrackIds()).containsExactly(7L, 8L);
            assertThat(read.getExecutionPackageId()).isEqualTo(6L);
            assertThat(read.getPossession().getCode()).isEqualTo(possession.getCode());

            Possession withoutCrew = possession();
            UUID bare = UUID.randomUUID();
            withoutCrew.addShift(shift(bare, "T-2"));
            possessions.saveAndFlush(withoutCrew);
            entityManager.clear();
            assertThat(possessionShifts.findOpenShift(bare, PossessionStatus.OPEN).orElseThrow().getCrewUsernames())
                    .as("un turno sin dotacion se guarda con el array vacio").isEmpty();
        }

        @Test
        void clearOfTrackIsWrittenOnce() {
            UUID shiftId = UUID.randomUUID();
            Possession possession = possession();
            possession.addShift(shift(shiftId, "T-1"));
            possessions.saveAndFlush(possession);

            assertThat(possessionShifts.markClear(possession.getId(), shiftId, "campo.tecnico1", "dev-1", true)).isEqualTo(1);
            assertThat(possessionShifts.markClear(possession.getId(), shiftId, "campo.tecnico2", "dev-2", false)).isZero();
            assertThat(possessionShifts.countByPossession_IdAndClearOfTrackAtIsNull(possession.getId())).isZero();
        }

        @Test
        void theSequenceIsOnlyHandedOutByAnOpenPossession() {
            Possession open = possessions.saveAndFlush(possession());
            assertThat(possessions.nextCommandSequence(open.getId())).contains(1L);
            assertThat(possessions.nextCommandSequence(open.getId())).contains(2L);
            assertThat(possessions.nextCommandSequence(UUID.randomUUID())).isEmpty();
        }
    }

    /**
     * La propiedad que lo sostiene todo: dos emisores a la vez, cada uno en su transaccion, y las
     * secuencias salen exactamente 1..N sin duplicados ni huecos; un tercero que toma un numero y
     * deshace no deja hueco. Sin transaccion de test a proposito: cada hilo confirma la suya.
     */
    @Test
    @Transactional(propagation = Propagation.NOT_SUPPORTED)
    void twoConcurrentEmittersGetAGaplessSequenceInCommitOrder() throws Exception {
        TransactionTemplate transaction = new TransactionTemplate(transactionManager);
        UUID possessionId = transaction.execute(status -> possessions.save(possession()).getId());
        try {
            int perThread = 100;
            CountDownLatch start = new CountDownLatch(1);
            ConcurrentLinkedQueue<Long> issued = new ConcurrentLinkedQueue<>();
            List<Thread> threads = new ArrayList<>();
            for (int emitter = 0; emitter < 2; emitter++) {
                threads.add(Thread.ofVirtual().start(() -> {
                    await(start);
                    for (int i = 0; i < perThread; i++) {
                        issued.add(transaction.execute(status -> {
                            long sequence = possessions.nextCommandSequence(possessionId).orElseThrow();
                            commands.insert(UUID.randomUUID(), possessionId, sequence, "SUPERVISOR_MESSAGE", null, null, false,
                                    Instant.now(), "campo.responsable", "{}");
                            return sequence;
                        }));
                    }
                }));
            }
            threads.add(Thread.ofVirtual().start(() -> {
                await(start);
                for (int i = 0; i < 20; i++) {
                    transaction.execute(status -> {
                        possessions.nextCommandSequence(possessionId).orElseThrow();
                        status.setRollbackOnly();
                        return null;
                    });
                }
            }));
            start.countDown();
            for (Thread thread : threads) {
                assertThat(thread.join(java.time.Duration.ofMinutes(2))).as("emitter finished").isTrue();
            }

            assertThat(issued).hasSize(2 * perThread);
            assertThat(issued).containsExactlyInAnyOrderElementsOf(LongStream.rangeClosed(1, 2L * perThread).boxed().toList());
            assertThat(commands.maxSequence(possessionId)).isEqualTo(2L * perThread);
        } finally {
            transaction.executeWithoutResult(status -> possessions.deleteById(possessionId));
        }
    }

    @Nested
    @DisplayName("Dispositivo y persona")
    class DeviceBindings {

        @Test
        void aDeviceIsOfItsFirstUserWhileThePossessionItJoinedIsOpen() {
            Possession night = possessions.saveAndFlush(possession());
            Possession elsewhere = possessions.saveAndFlush(possession());
            String device = "dev-" + UUID.randomUUID();

            assertThat(deviceBindings.bind(device, "campo.tecnico1", night.getId())).isEqualTo(1);
            assertThat(deviceBindings.bind(device, "campo.tecnico2", night.getId())).as("de otra persona").isZero();
            assertThat(deviceBindings.bind(device, "campo.tecnico2", elsewhere.getId())).as("ni desde otra posesion").isZero();
            assertThat(deviceBindings.bind(device, "campo.responsable", night.getId())).isZero();
            assertThat(deviceBindings.bind(device, "campo.tecnico1", night.getId())).as("la misma persona, otra vez").isEqualTo(1);
            assertThat(deviceBindings.findById(device)).get().satisfies(binding -> {
                assertThat(binding.getUsername()).isEqualTo("campo.tecnico1");
                assertThat(binding.getPossessionId()).isEqualTo(night.getId());
            });
        }

        private void close(Possession possession) {
            possession.setStatus(PossessionStatus.CLOSED);
            possession.setClosedAt(Instant.now());
            possession.setClosedBy("campo.responsable");
            possessions.saveAndFlush(possession);
        }

        @Test
        void theSameUserTakesTheDeviceToAnotherPossessionAndAClosedPossessionReleasesIt() {
            Possession night = possessions.saveAndFlush(possession());
            Possession next = possessions.saveAndFlush(possession());
            String device = "dev-" + UUID.randomUUID();
            assertThat(deviceBindings.bind(device, "campo.tecnico1", night.getId())).isEqualTo(1);

            assertThat(deviceBindings.bind(device, "campo.tecnico1", next.getId())).isEqualTo(1);
            close(night);
            assertThat(deviceBindings.bind(device, "campo.tecnico2", next.getId())).as("lo tiene en una posesion abierta").isZero();

            close(next);
            Possession later = possessions.saveAndFlush(possession());
            assertThat(deviceBindings.bind(device, "campo.tecnico2", later.getId())).as("suelto: la posesion se cerro").isEqualTo(1);
            assertThat(deviceBindings.bind(device, "campo.tecnico1", later.getId())).as("ahora es de la segunda persona").isZero();
            entityManager.clear();
            assertThat(deviceBindings.findById(device)).get().satisfies(binding -> {
                assertThat(binding.getUsername()).isEqualTo("campo.tecnico2");
                assertThat(binding.getPossessionId()).isEqualTo(later.getId());
            });
        }
    }

    /**
     * Lo que hace que valga con varias replicas: muchas personas se unen a la vez con el mismo
     * dispositivo nuevo, cada una en su transaccion, y la base se lo da a una sola. Sin transaccion
     * de test a proposito: cada hilo confirma la suya.
     */
    @Test
    @Transactional(propagation = Propagation.NOT_SUPPORTED)
    void concurrentJoinsWithTheSameDeviceBindItToExactlyOneUser() throws Exception {
        TransactionTemplate transaction = new TransactionTemplate(transactionManager);
        UUID possessionId = transaction.execute(status -> possessions.save(possession()).getId());
        try {
            int users = 8;
            for (int round = 0; round < 10; round++) {
                String device = "dev-race-" + UUID.randomUUID();
                CountDownLatch start = new CountDownLatch(1);
                ConcurrentLinkedQueue<String> winners = new ConcurrentLinkedQueue<>();
                List<Thread> threads = new ArrayList<>();
                for (int user = 0; user < users; user++) {
                    String username = "campo.tecnico" + user;
                    threads.add(Thread.ofVirtual().start(() -> {
                        await(start);
                        if (transaction.execute(status -> deviceBindings.bind(device, username, possessionId)) == 1) {
                            winners.add(username);
                        }
                    }));
                }
                start.countDown();
                for (Thread thread : threads) {
                    assertThat(thread.join(java.time.Duration.ofMinutes(2))).as("join finished").isTrue();
                }

                assertThat(winners).as("una sola persona se queda el dispositivo").hasSize(1);
                String holder = transaction.execute(status -> deviceBindings.findById(device).orElseThrow().getUsername());
                assertThat(holder).isEqualTo(winners.peek());
            }
        } finally {
            // La liga se va con su posesion (on delete cascade).
            transaction.executeWithoutResult(status -> possessions.deleteById(possessionId));
        }
    }

    /**
     * Lo que hace que el reintento valga con varias replicas: muchas pasadas a la vez sobre los
     * mismos eventos vencidos. Solo una consigue el cerrojo de sesion, y cada evento se reclama una
     * sola vez aunque todas lo intenten. Sin transaccion de test: cada hilo confirma las suyas.
     */
    @Test
    @Transactional(propagation = Propagation.NOT_SUPPORTED)
    void concurrentRetryPassesRunOneAtATimeAndClaimEachDueEventOnce() throws Exception {
        TransactionTemplate transaction = new TransactionTemplate(transactionManager);
        Possession possession = transaction.execute(status -> possessions.save(possession()));
        long key = SessionAdvisoryLock.keyOf("test.sync-retry." + UUID.randomUUID());
        try {
            Instant now = Instant.now();
            String device = "dev-pass-" + UUID.randomUUID();
            List<UUID> due = transaction.execute(status -> LongStream.rangeClosed(1, 20)
                    .mapToObj(sequence -> insertTaskEvent(possession, device, sequence, now.minusSeconds(1))).toList());

            // Reclamar sin cerrojo: ocho hilos sobre los mismos veinte eventos, y cada uno es de uno solo.
            CountDownLatch start = new CountDownLatch(1);
            ConcurrentLinkedQueue<UUID> claimed = new ConcurrentLinkedQueue<>();
            List<Thread> threads = new ArrayList<>();
            for (int replica = 0; replica < 8; replica++) {
                threads.add(Thread.ofVirtual().start(() -> {
                    await(start);
                    for (UUID id : due) {
                        if (transaction.execute(status -> events.claimForRetry(id, now, now.plusSeconds(80))) == 1) {
                            claimed.add(id);
                        }
                    }
                }));
            }
            start.countDown();
            for (Thread thread : threads) {
                assertThat(thread.join(java.time.Duration.ofMinutes(2))).isTrue();
            }
            assertThat(claimed).as("cada evento vencido, reclamado una sola vez").containsExactlyInAnyOrderElementsOf(due);

            // El cerrojo de la pasada: mientras una sesion lo tiene, las demas no corren; al soltarlo, si.
            CountDownLatch inside = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            Thread holder = Thread.ofVirtual().start(() -> sessionLock.runIfFree(key, () -> {
                inside.countDown();
                await(release);
            }));
            await(inside);
            java.util.concurrent.atomic.AtomicInteger ran = new java.util.concurrent.atomic.AtomicInteger();
            assertThat(sessionLock.runIfFree(key, ran::incrementAndGet)).as("otra replica tiene la pasada").isFalse();
            release.countDown();
            assertThat(holder.join(java.time.Duration.ofSeconds(30))).isTrue();
            assertThat(sessionLock.runIfFree(key, ran::incrementAndGet)).isTrue();
            assertThat(ran).hasValue(1);

            // Lo que lance el trabajo sale con el cerrojo ya suelto.
            assertThatThrownBy(() -> sessionLock.runIfFree(key, () -> {
                throw new IllegalStateException("boom");
            })).isInstanceOf(IllegalStateException.class);
            assertThat(sessionLock.runIfFree(key, ran::incrementAndGet)).isTrue();
        } finally {
            // Los eventos se van con su posesion (on delete cascade).
            transaction.executeWithoutResult(status -> possessions.deleteById(possession.getId()));
        }
    }

    @AfterEach
    void nothingLeaks() {
        // Los tests transaccionales se deshacen solos; el de concurrencia limpia lo suyo.
    }

    private static void await(CountDownLatch latch) {
        try {
            assertThat(latch.await(30, TimeUnit.SECONDS)).isTrue();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(interrupted);
        }
    }

    /**
     * Un codigo unico por fila: la base la comparten los tests del servicio gRPC, que crean
     * posesiones de verdad con la secuencia, asi que un codigo fijo acaba chocando.
     */
    private static Possession possession() {
        return Possession.builder()
                .code("PT-" + UUID.randomUUID().toString().substring(0, 12))
                .status(PossessionStatus.OPEN)
                .shiftDate(LocalDate.of(2026, 10, 9))
                .endsAt(Instant.parse("2026-10-10T05:00:00Z"))
                .openedAt(Instant.now())
                .openedBy("campo.responsable")
                .build();
    }

    private static PossessionShift shift(UUID shiftId, String teamCode) {
        return PossessionShift.builder()
                .shiftId(shiftId)
                .teamCode(teamCode)
                .teamName("Equipo " + teamCode)
                .build();
    }

    private int insertEvent(Possession possession, UUID shiftId, String deviceId, long sequence) {
        return events.insertIfMissing(UUID.randomUUID(), deviceId, sequence, possession.getId(), shiftId, "COMMAND_ACK",
                Instant.now(), "campo.tecnico1", "{\"deviceId\":\"" + deviceId + "\"}", "NOT_REQUIRED", null);
    }

    private void arrivedAt(UUID eventId, Instant receivedAt) {
        assertThat(entityManager.createNativeQuery("update field_event set received_at = :receivedAt where id = :id")
                .setParameter("receivedAt", java.sql.Timestamp.from(receivedAt)).setParameter("id", eventId).executeUpdate()).isEqualTo(1);
    }

    private UUID insertTaskEvent(Possession possession, String deviceId, long sequence, Instant nextAttemptAt) {
        UUID id = UUID.randomUUID();
        assertThat(events.insertIfMissing(id, deviceId, sequence, possession.getId(), UUID.randomUUID(), "TASK_STARTED",
                Instant.now(), "campo.tecnico1", "{}", "PENDING", nextAttemptAt)).isEqualTo(1);
        return id;
    }

    private UUID insertCommand(Possession possession, long sequence, String idempotencyKey) {
        return insertCommand(possession, sequence, idempotencyKey, null);
    }

    private UUID insertCommand(Possession possession, long sequence, String idempotencyKey, UUID targetShiftId) {
        UUID id = UUID.randomUUID();
        commands.insert(id, possession.getId(), sequence, "EVACUATE_NOW", targetShiftId, idempotencyKey, true,
                Instant.now(), "campo.responsable", "{\"commandId\":\"" + id + "\"}");
        return id;
    }
}
