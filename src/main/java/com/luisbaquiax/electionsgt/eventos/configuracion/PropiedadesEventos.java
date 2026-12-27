package com.luisbaquiax.electionsgt.eventos.configuracion;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;
import java.util.regex.Pattern;

/**
 * Propiedades {@code eventos.*}.
 *
 * @param servicio nombre corto: primer segmento de sus llaves, prefijo de sus colas y valor de
 *                 {@code processed_event.consumer}
 * @param esquema  esquema de PostgreSQL con {@code outbox_event} y {@code processed_event}
 */
@ConfigurationProperties(prefix = "eventos")
public record PropiedadesEventos(String servicio, String esquema, Outbox outbox) {

    private static final Pattern SERVICIO = Pattern.compile("[a-z0-9-]+");
    private static final Pattern ESQUEMA = Pattern.compile("[a-z_][a-z0-9_]*");

    public PropiedadesEventos {
        if (servicio == null || !SERVICIO.matcher(servicio).matches())
            throw new IllegalArgumentException("Falta eventos.servicio o no es válido");
        // El esquema se concatena en el SQL: solo se admite un identificador simple.
        if (esquema == null || !ESQUEMA.matcher(esquema).matches())
            throw new IllegalArgumentException("Falta eventos.esquema o no es válido");
    }

    /**
     * @param habilitado         falso en los servicios que solo consumen
     * @param intervalo          pausa entre ciclos de publicación
     * @param lote               eventos por ciclo
     * @param esperaConfirmacion tiempo máximo para que RabbitMQ confirme cada evento
     * @param retencion          cuánto se conservan los ya publicados
     * @param limpiezaCron       cuándo se borran
     */
    public record Outbox(
            boolean habilitado,
            Duration intervalo,
            int lote,
            Duration esperaConfirmacion,
            Duration retencion,
            String limpiezaCron) {
    }

    public String tablaOutbox() {
        return esquema + ".outbox_event";
    }

    public String tablaProcesados() {
        return esquema + ".processed_event";
    }
}
