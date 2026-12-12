package com.alejandro.mtofield.configuration.maintenance;

import jakarta.validation.constraints.NotBlank;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;

/**
 * Integracion con mto-maintenance ({@code app.maintenance.*}).
 *
 * @param enabled              con false el cliente es un NoOp que devuelve turnos sinteticos, y la
 *                             aplicacion arranca sin mto-maintenance ni cuenta de servicio
 * @param baseUrl              raiz de mto-maintenance (en local el 8083; en compose, el nombre del servicio)
 * @param clientRegistrationId registro de spring.security.oauth2.client con el que se pide el token de servicio
 * @param circuitBreaker       umbrales del circuito que aisla a este servicio de un mantenimiento caido
 * @param syncRetry            el reintento de los eventos de tarea que mto-maintenance no contesto
 */
@Validated
@ConfigurationProperties(prefix = "app.maintenance")
public record MaintenanceProperties(
        boolean enabled,
        @NotBlank String baseUrl,
        @NotBlank String clientRegistrationId,
        CircuitBreaker circuitBreaker,
        SyncRetry syncRetry
) {

    public MaintenanceProperties {
        if (circuitBreaker == null) {
            circuitBreaker = new CircuitBreaker(10, 5, 50, Duration.ofSeconds(30), Duration.ofSeconds(10));
        }
        if (syncRetry == null) {
            syncRetry = new SyncRetry(true, Duration.ofMinutes(1), null, 0);
        }
    }

    /**
     * @param slidingWindowSize       llamadas que se miran para calcular la tasa de fallo
     * @param minimumNumberOfCalls    por debajo de esto no se calcula la tasa
     * @param failureRateThreshold    porcentaje de fallos a partir del cual el circuito abre
     * @param waitDurationInOpenState tiempo que el circuito permanece abierto antes de probar de nuevo
     * @param timeout                 tiempo maximo de una llamada antes de contarla como fallo
     */
    public record CircuitBreaker(
            int slidingWindowSize,
            int minimumNumberOfCalls,
            int failureRateThreshold,
            Duration waitDurationInOpenState,
            Duration timeout
    ) {
    }

    /**
     * @param enabled     si se reintentan los eventos FAILED (apagado en los tests)
     * @param interval    cada cuanto corre una pasada, y la espera de un evento tras su primer intento sin respuesta
     * @param maxInterval el techo de la espera de un evento, que se dobla con cada intento sin respuesta (30 min)
     * @param maxAttempts los intentos sin respuesta tras los que un evento se abandona (30: con los valores
     *                    por defecto, unas trece horas de mto-maintenance sin contestarle)
     */
    public record SyncRetry(boolean enabled, Duration interval, Duration maxInterval, int maxAttempts) {

        static final Duration DEFAULT_MAX_INTERVAL = Duration.ofMinutes(30);
        static final int DEFAULT_MAX_ATTEMPTS = 30;

        public SyncRetry {
            if (interval == null || interval.isZero() || interval.isNegative()) {
                throw new IllegalArgumentException("app.maintenance.sync-retry.interval must be a positive duration");
            }
            if (maxInterval == null) {
                maxInterval = interval.compareTo(DEFAULT_MAX_INTERVAL) > 0 ? interval : DEFAULT_MAX_INTERVAL;
            }
            if (maxInterval.compareTo(interval) < 0) {
                throw new IllegalArgumentException("app.maintenance.sync-retry.max-interval must not be below interval");
            }
            if (maxAttempts == 0) {
                maxAttempts = DEFAULT_MAX_ATTEMPTS;
            }
            if (maxAttempts < 0) {
                throw new IllegalArgumentException("app.maintenance.sync-retry.max-attempts must be positive");
            }
        }

        public SyncRetry(boolean enabled, Duration interval) {
            this(enabled, interval, null, 0);
        }

        /**
         * Lo que espera un evento tras su intento sin respuesta numero {@code failedAttempts} (el primero
         * es el 1): el intervalo, doblado con cada intento, hasta el techo.
         */
        public Duration delayAfter(int failedAttempts) {
            int doublings = Math.max(failedAttempts, 1) - 1;
            if (doublings >= Long.SIZE - 2) {
                return maxInterval;
            }
            long factor = 1L << doublings;
            if (interval.toMillis() > maxInterval.toMillis() / factor) {
                return maxInterval;
            }
            return interval.multipliedBy(factor);
        }
    }
}
