package com.alejandro.mtofield.application.exception;

/**
 * mto-maintenance no ha contestado: red, tiempo agotado, un 5xx, el circuito abierto o la cuenta
 * de servicio rechazada. Lo que se le iba a contar queda FAILED y se reintenta.
 */
public class MaintenanceUnavailableException extends BusinessException {

    public static final String REASON = "MAINTENANCE_UNAVAILABLE";

    private boolean circuitOpen;

    public MaintenanceUnavailableException(String message) {
        super(REASON, message);
    }

    public MaintenanceUnavailableException(String message, Throwable cause) {
        super(REASON, message);
        initCause(cause);
    }

    /**
     * El circuito 'maintenance' esta abierto: la llamada ni siquiera salio. No es un intento contra
     * mto-maintenance, y quien reintenta no lo cuenta como tal.
     */
    public static MaintenanceUnavailableException circuitOpen(String message, Throwable cause) {
        MaintenanceUnavailableException exception = new MaintenanceUnavailableException(message, cause);
        exception.circuitOpen = true;
        return exception;
    }

    public boolean isCircuitOpen() {
        return circuitOpen;
    }
}
