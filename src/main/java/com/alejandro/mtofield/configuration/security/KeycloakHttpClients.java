package com.alejandro.mtofield.configuration.security;

import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.http.converter.FormHttpMessageConverter;
import org.springframework.security.oauth2.client.OAuth2AuthorizedClientProvider;
import org.springframework.security.oauth2.client.OAuth2AuthorizedClientProviderBuilder;
import org.springframework.security.oauth2.client.endpoint.RestClientClientCredentialsTokenResponseClient;
import org.springframework.security.oauth2.client.http.OAuth2ErrorResponseErrorHandler;
import org.springframework.security.oauth2.core.http.converter.OAuth2AccessTokenResponseHttpMessageConverter;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestOperations;
import org.springframework.web.client.RestTemplate;

import java.net.http.HttpClient;
import java.time.Duration;

/**
 * Los clientes HTTP con plazo de las dos llamadas a Keycloak que hace Spring Security: el endpoint de token
 * (OAuth2 client) y el JWK Set (resource server). Son los que Spring Security construye por defecto, con los
 * mismos conversores y el mismo manejador de errores, mas los plazos de {@link KeycloakHttpProperties}.
 */
public final class KeycloakHttpClients {

    private KeycloakHttpClients() {
    }

    /**
     * El proveedor de {@code client_credentials} para un {@code AuthorizedClientServiceOAuth2AuthorizedClientManager}
     * construido a mano ({@code setAuthorizedClientProvider}): el de por defecto del gestor, con el endpoint
     * de token bajo plazo.
     */
    public static OAuth2AuthorizedClientProvider clientCredentialsProvider(KeycloakHttpProperties properties) {
        RestClientClientCredentialsTokenResponseClient tokenClient = new RestClientClientCredentialsTokenResponseClient();
        tokenClient.setRestClient(tokenRestClient(properties.tokenConnectTimeout(), properties.tokenReadTimeout()));
        return OAuth2AuthorizedClientProviderBuilder.builder()
                .clientCredentials(clientCredentials -> clientCredentials.accessTokenResponseClient(tokenClient))
                .build();
    }

    /**
     * El {@code RestClient} del endpoint de token. Repite el que crea
     * {@code AbstractRestClientOAuth2AccessTokenResponseClient} en su constructor (Spring Security 7.1): el
     * conversor de formulario para la peticion, el de la respuesta de token y el manejador que convierte el
     * 400 con {@code {"error": ...}} en {@code OAuth2AuthorizationException} con su codigo. Sin ellos {@code setRestClient} deja un
     * cliente que no sabe leer la respuesta. Lo unico que cambia es la fabrica de peticiones: el
     * {@code HttpClient} de la JDK, que es tambien el que usa por defecto, con plazo de conexion y de
     * respuesta. No la de {@code HttpURLConnection} ({@code SimpleClientHttpRequestFactory}): con ella el 401
     * con el que Keycloak rechaza un secreto llega sin cuerpo y se pierde el motivo.
     */
    public static RestClient tokenRestClient(Duration connectTimeout, Duration readTimeout) {
        JdkClientHttpRequestFactory requestFactory = new JdkClientHttpRequestFactory(HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(connectTimeout)
                .build());
        requestFactory.setReadTimeout(readTimeout);
        return RestClient.builder()
                .requestFactory(requestFactory)
                .configureMessageConverters(converters -> converters
                        .addCustomConverter(new FormHttpMessageConverter())
                        .addCustomConverter(new OAuth2AccessTokenResponseHttpMessageConverter()))
                .defaultStatusHandler(new OAuth2ErrorResponseErrorHandler())
                .build();
    }

    /**
     * El {@code RestOperations} del JWK Set para {@code NimbusJwtDecoder.withJwkSetUri(...).restOperations(...)}:
     * el mismo {@code RestTemplate} sobre {@code SimpleClientHttpRequestFactory} que usa el decodificador por
     * defecto ({@code RestTemplateWithDefaultTimeouts}), con estos plazos en vez de sus 30 s y 30 s.
     */
    public static RestOperations jwkSetRestOperations(Duration connectTimeout, Duration readTimeout) {
        SimpleClientHttpRequestFactory requestFactory = new SimpleClientHttpRequestFactory();
        requestFactory.setConnectTimeout(connectTimeout);
        requestFactory.setReadTimeout(readTimeout);
        return new RestTemplate(requestFactory);
    }
}
