package com.alejandro.mtofield.configuration.security;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

import java.time.Duration;

/**
 * Los plazos de las dos llamadas a Keycloak que Spring Security hace por su cuenta ({@code app.keycloak.http.*})
 * y que, sin esto, no tenian uno razonable: pedir el token de la cuenta de servicio con la que se
 * llama a mto-maintenance (sin plazo ninguno: un Keycloak que acepta la conexion y no contesta colgaba al que
 * llamaba hasta que lo cortaba el circuito) y descargar el JWK Set
 * con el que se validan los JWT (30 s de conexion y 30 s de lectura, el triple del plazo de una llamada a mto-maintenance).
 *
 * @param tokenConnectTimeout  conectar con el endpoint de token
 * @param tokenReadTimeout     la respuesta entera del endpoint de token
 * @param jwkSetConnectTimeout conectar con el JWK Set
 * @param jwkSetReadTimeout    cada lectura de la respuesta del JWK Set
 */
@ConfigurationProperties(prefix = "app.keycloak.http")
public record KeycloakHttpProperties(@DefaultValue("2s") Duration tokenConnectTimeout,
                                     @DefaultValue("5s") Duration tokenReadTimeout,
                                     @DefaultValue("2s") Duration jwkSetConnectTimeout,
                                     @DefaultValue("3s") Duration jwkSetReadTimeout) {

    public KeycloakHttpProperties {
        requirePositive(tokenConnectTimeout, "app.keycloak.http.token-connect-timeout");
        requirePositive(tokenReadTimeout, "app.keycloak.http.token-read-timeout");
        requirePositive(jwkSetConnectTimeout, "app.keycloak.http.jwk-set-connect-timeout");
        requirePositive(jwkSetReadTimeout, "app.keycloak.http.jwk-set-read-timeout");
    }

    /** Un plazo a cero o negativo es, para el cliente HTTP, no tener plazo: mejor no arrancar. */
    private static void requirePositive(Duration value, String property) {
        if (value == null || value.isZero() || value.isNegative()) {
            throw new IllegalArgumentException(property + " must be a positive duration");
        }
    }
}
