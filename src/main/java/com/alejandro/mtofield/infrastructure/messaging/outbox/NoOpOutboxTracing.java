package com.alejandro.mtofield.infrastructure.messaging.outbox;

/**
 * Implementacion para cuando no hay trazabilidad: sin bridge en el classpath no hay {@code Tracer}.
 * Con {@code management.tracing.export.enabled=false} si lo hay, pero su propagador es el que no hace nada:
 * no se exporta y no viaja {@code traceparent}.
 * <p>
 * El outbox no puede depender de que haya un Tracer: publicar eventos es su trabajo,
 * trazarlos es un extra.
 */
public class NoOpOutboxTracing implements OutboxTracing {

    @Override
    public OutboxTraceContext capture() {
        return OutboxTraceContext.EMPTY;
    }

    @Override
    public Scope startPublishScope(OutboxRecord record) {
        return Scope.NOOP;
    }
}
