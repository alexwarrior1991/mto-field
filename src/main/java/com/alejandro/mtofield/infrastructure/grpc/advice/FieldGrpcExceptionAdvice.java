package com.alejandro.mtofield.infrastructure.grpc.advice;

import com.alejandro.mtofield.application.exception.BusinessException;
import com.alejandro.mtofield.application.exception.InvalidPossessionRequestException;
import com.alejandro.mtofield.application.exception.MaintenanceRejectedException;
import com.alejandro.mtofield.application.exception.MaintenanceUnavailableException;
import com.alejandro.mtofield.application.exception.PossessionNotAllClearException;
import com.alejandro.mtofield.application.exception.PossessionNotFoundException;
import com.alejandro.mtofield.application.exception.PossessionNotOpenException;
import com.alejandro.mtofield.application.exception.ShiftAlreadyInOpenPossessionException;
import com.alejandro.mtofield.application.exception.ShiftNotInOpenPossessionException;
import com.alejandro.mtofield.domain.model.ShiftNotWorkableException;
import com.alejandro.mtofield.infrastructure.grpc.GrpcErrors;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import jakarta.validation.ConstraintViolationException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.grpc.server.advice.GrpcAdvice;
import org.springframework.grpc.server.advice.GrpcExceptionHandler;
import org.springframework.transaction.CannotCreateTransactionException;

import java.util.Map;

/**
 * Lo que cierra una llamada, traducido a un estado gRPC con {@code google.rpc.ErrorInfo}.
 *
 * <p>Solo para las RPC unarias y para abrir un stream. Dentro de un {@code TeamChannel}, un error
 * de negocio de un mensaje se contesta en banda con {@code EventResult{REJECTED}}: cerrar el stream
 * por un acuse mal formado dejaria al equipo sin canal.</p>
 */
@GrpcAdvice
public class FieldGrpcExceptionAdvice {

    private static final Logger LOGGER = LoggerFactory.getLogger(FieldGrpcExceptionAdvice.class);

    public static final String PENDING_TEAMS = "pending_teams";
    public static final String MAINTENANCE_STATUS = "maintenance_status";
    public static final String MAINTENANCE_ERROR_CODE = "maintenance_error_code";
    public static final String REASON_DATABASE_UNAVAILABLE = "DATABASE_UNAVAILABLE";

    @GrpcExceptionHandler(PossessionNotFoundException.class)
    public StatusRuntimeException notFound(PossessionNotFoundException exception) {
        return GrpcErrors.of(Status.Code.NOT_FOUND, exception.getReason(), exception.getMessage());
    }

    @GrpcExceptionHandler(PossessionNotAllClearException.class)
    public StatusRuntimeException notAllClear(PossessionNotAllClearException exception) {
        return GrpcErrors.of(Status.Code.FAILED_PRECONDITION, exception.getReason(), exception.getMessage(),
                Map.of(PENDING_TEAMS, String.join(",", exception.getPendingTeams())));
    }

    @GrpcExceptionHandler({PossessionNotOpenException.class, ShiftAlreadyInOpenPossessionException.class, ShiftNotInOpenPossessionException.class})
    public StatusRuntimeException failedPrecondition(BusinessException exception) {
        return GrpcErrors.of(Status.Code.FAILED_PRECONDITION, exception.getReason(), exception.getMessage());
    }

    @GrpcExceptionHandler(ShiftNotWorkableException.class)
    public StatusRuntimeException shiftNotWorkable(ShiftNotWorkableException exception) {
        return GrpcErrors.of(Status.Code.FAILED_PRECONDITION, "SHIFT_NOT_WORKABLE", exception.getMessage(),
                Map.of("shift_id", exception.getShiftId().toString(), "status", exception.getStatus()));
    }

    /** mto-maintenance no contesta: la llamada se puede repetir cuando vuelva. */
    @GrpcExceptionHandler(MaintenanceUnavailableException.class)
    public StatusRuntimeException maintenanceUnavailable(MaintenanceUnavailableException exception) {
        return GrpcErrors.of(Status.Code.UNAVAILABLE, exception.getReason(), exception.getMessage());
    }

    /** mto-maintenance ha dicho que no, con su codigo: no se repite tal cual. */
    @GrpcExceptionHandler(MaintenanceRejectedException.class)
    public StatusRuntimeException maintenanceRejected(MaintenanceRejectedException exception) {
        Map<String, String> metadata = exception.getErrorCode() == null
                ? Map.of(MAINTENANCE_STATUS, String.valueOf(exception.getStatus()))
                : Map.of(MAINTENANCE_STATUS, String.valueOf(exception.getStatus()), MAINTENANCE_ERROR_CODE, exception.getErrorCode());
        return GrpcErrors.of(Status.Code.FAILED_PRECONDITION, exception.getReason(), exception.getMessage(), metadata);
    }

    /**
     * No hay conexion con la base: el pool agotado (nadie devolvio una en
     * {@code spring.datasource.hikari.connection-timeout}) o la base caida. No se ha escrito nada y la
     * llamada se puede repetir: UNAVAILABLE, que es lo que un cliente gRPC reintenta, y no el UNKNOWN de
     * un fallo sin traducir. El detalle (la URL, el pool) se queda en el log, no viaja.
     */
    @GrpcExceptionHandler({CannotCreateTransactionException.class, DataAccessResourceFailureException.class})
    public StatusRuntimeException databaseUnavailable(RuntimeException exception) {
        LOGGER.warn("No database connection for a call: {}", exception.toString());
        return GrpcErrors.of(Status.Code.UNAVAILABLE, REASON_DATABASE_UNAVAILABLE, "The database is not available right now; retry the call");
    }

    @GrpcExceptionHandler(InvalidPossessionRequestException.class)
    public StatusRuntimeException invalidRequest(InvalidPossessionRequestException exception) {
        return GrpcErrors.of(Status.Code.INVALID_ARGUMENT, exception.getReason(), exception.getMessage());
    }

    @GrpcExceptionHandler(IllegalArgumentException.class)
    public StatusRuntimeException illegalArgument(IllegalArgumentException exception) {
        return GrpcErrors.of(Status.Code.INVALID_ARGUMENT, "INVALID_ARGUMENT", exception.getMessage());
    }

    @GrpcExceptionHandler(ConstraintViolationException.class)
    public StatusRuntimeException constraintViolation(ConstraintViolationException exception) {
        return GrpcErrors.of(Status.Code.INVALID_ARGUMENT, "INVALID_ARGUMENT", exception.getMessage());
    }

    /** Cualquier otro error de negocio que no tenga su codigo arriba: la llamada no procede, con su motivo. */
    @GrpcExceptionHandler(BusinessException.class)
    public StatusRuntimeException business(BusinessException exception) {
        return GrpcErrors.of(Status.Code.FAILED_PRECONDITION, exception.getReason(), exception.getMessage());
    }
}
