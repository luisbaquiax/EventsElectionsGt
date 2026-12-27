package com.luisbaquiax.electionsgt.eventos.mensajeria.publicacion;

import com.luisbaquiax.electionsgt.eventos.configuracion.PropiedadesEventos;
import com.luisbaquiax.electionsgt.eventos.contrato.ConvertidorEventos;
import com.luisbaquiax.electionsgt.eventos.contrato.SobreEvento;
import com.luisbaquiax.electionsgt.eventos.mensajeria.rabbit.TopologiaEventos;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.AmqpException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Envía a RabbitMQ los eventos pendientes de {@code outbox_event}, en orden, y los marca como
 * publicados cuando RabbitMQ confirma que los recibió en alguna cola.
 *
 * <p>La entrega es al menos una vez: si el servicio cae entre la confirmación y la marca, el evento
 * se reenvía y el consumidor lo descarta con {@code processed_event}.
 *
 * <p>La transacción queda abierta durante el envío a propósito: {@code FOR UPDATE SKIP LOCKED}
 * evita que dos instancias publiquen la misma fila. El lote y la espera acotan su duración.
 */
public class PublicadorOutbox {

    private static final Logger LOG = LoggerFactory.getLogger(PublicadorOutbox.class);
    private static final int INTENTOS_ALERTA = 10;
    private static final int LARGO_ERROR = 500;

    private final JdbcClient jdbc;
    private final RabbitTemplate rabbit;
    private final ConvertidorEventos convertidor;
    private final TransactionTemplate transacciones;
    private final PropiedadesEventos propiedades;

    public PublicadorOutbox(
            JdbcClient jdbc,
            RabbitTemplate rabbit,
            ConvertidorEventos convertidor,
            TransactionTemplate transacciones,
            PropiedadesEventos propiedades) {

        if (!rabbit.getConnectionFactory().isPublisherConfirms())
            throw new IllegalStateException(
                    "El outbox necesita spring.rabbitmq.publisher-confirm-type=correlated");
        this.jdbc = jdbc;
        this.rabbit = rabbit;
        this.convertidor = convertidor;
        this.transacciones = transacciones;
        this.propiedades = propiedades;
    }

    @Scheduled(fixedDelayString = "${eventos.outbox.intervalo}")
    public void publicarPendientes() {
        try {
            transacciones.executeWithoutResult(estado -> publicarLote());
        } catch (RuntimeException ex) {
            LOG.warn("No se pudo procesar el outbox: {}", ex.toString());
        }
    }

    /** Borra los eventos publicados cuya retención ya venció. Los pendientes nunca se borran. */
    @Scheduled(cron = "${eventos.outbox.limpieza-cron}")
    public void limpiarPublicados() {
        try {
            jdbc.sql("DELETE FROM %s WHERE published_at < now() - make_interval(secs => :segundos)"
                            .formatted(propiedades.tablaOutbox()))
                    .param("segundos", propiedades.outbox().retencion().toSeconds())
                    .update();
        } catch (RuntimeException ex) {
            LOG.warn("No se pudo limpiar el outbox: {}", ex.toString());
        }
    }

    private void publicarLote() {
        for (Pendiente evento : buscarPendientes()) {
            try {
                enviar(evento);
                marcarPublicado(evento.id());
            } catch (FailedDeliveryException ex) {
                registrarFallo(evento, ex.getMessage());
                // Se detiene el lote para conservar el orden; se retoma en el siguiente ciclo.
                return;
            }
        }
    }

    private List<Pendiente> buscarPendientes() {
        return jdbc.sql("""
                        SELECT id, aggregate_id, event_type, event_version, routing_key, trace_id,
                               CAST(payload AS text) AS payload, occurred_at
                          FROM %s
                         WHERE published_at IS NULL
                         ORDER BY created_at, id
                         LIMIT :lote
                           FOR UPDATE SKIP LOCKED
                        """.formatted(propiedades.tablaOutbox()))
                .param("lote", propiedades.outbox().lote())
                .query((fila, numero) -> Pendiente.desde(fila))
                .list();
    }

    private void enviar(Pendiente evento) {
        CorrelationData confirmacion = new CorrelationData(evento.id().toString());
        try {
            rabbit.send(
                    TopologiaEventos.EXCHANGE,
                    evento.llaveRuteo(),
                    construirMensaje(evento),
                    confirmacion);
            CorrelationData.Confirm respuesta = confirmacion.getFuture().get(
                    propiedades.outbox().esperaConfirmacion().toMillis(),
                    TimeUnit.MILLISECONDS);
            if (!respuesta.ack())
                throw new FailedDeliveryException("RabbitMQ rechazó el mensaje");
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new FailedDeliveryException("Envío interrumpido");
        } catch (TimeoutException ex) {
            throw new FailedDeliveryException("RabbitMQ no confirmó a tiempo");
        } catch (ExecutionException | AmqpException ex) {
            throw new FailedDeliveryException(ex.toString());
        }
        if (confirmacion.getReturned() != null)
            throw new FailedDeliveryException("Ninguna cola recibe " + evento.llaveRuteo());
    }

    private Message construirMensaje(Pendiente evento) {
        SobreEvento<?> sobre = new SobreEvento<>(
                evento.id(),
                evento.tipo(),
                evento.version(),
                evento.ocurridoEn().toInstant(),
                propiedades.servicio(),
                evento.idAgregado(),
                evento.traceId(),
                convertidor.leerArbol(evento.datos()));
        Message mensaje = MessageBuilder.withBody(convertidor.serializar(sobre))
                .setContentType("application/json")
                .setContentEncoding("UTF-8")
                .setMessageId(evento.id().toString())
                .setType(evento.tipo())
                .setDeliveryMode(MessageDeliveryMode.PERSISTENT)
                .build();
        if (evento.traceId() != null)
            mensaje.getMessageProperties().setHeader("traceId", evento.traceId());
        return mensaje;
    }

    private void marcarPublicado(UUID id) {
        jdbc.sql("""
                        UPDATE %s
                           SET published_at = now(), attempts = attempts + 1, last_error = NULL
                         WHERE id = :id
                        """.formatted(propiedades.tablaOutbox()))
                .param("id", id)
                .update();
    }

    private void registrarFallo(Pendiente evento, String error) {
        int intentos = jdbc.sql("""
                        UPDATE %s
                           SET attempts = attempts + 1, last_error = :error
                         WHERE id = :id
                        RETURNING attempts
                        """.formatted(propiedades.tablaOutbox()))
                .param("id", evento.id())
                .param("error", error.substring(0, Math.min(error.length(), LARGO_ERROR)))
                .query(Integer.class)
                .single();
        if (intentos >= INTENTOS_ALERTA)
            LOG.error("El evento {} ({}) lleva {} intentos sin publicarse: {}",
                    evento.id(), evento.tipo(), intentos, error);
        else
            LOG.warn("No se pudo publicar el evento {} ({}): {}",
                    evento.id(), evento.tipo(), error);
    }

    private record Pendiente(
            UUID id,
            String idAgregado,
            String tipo,
            int version,
            String llaveRuteo,
            String traceId,
            String datos,
            OffsetDateTime ocurridoEn) {

        static Pendiente desde(ResultSet fila) throws SQLException {
            return new Pendiente(
                    fila.getObject("id", UUID.class),
                    fila.getString("aggregate_id"),
                    fila.getString("event_type"),
                    fila.getInt("event_version"),
                    fila.getString("routing_key"),
                    fila.getString("trace_id"),
                    fila.getString("payload"),
                    fila.getObject("occurred_at", OffsetDateTime.class));
        }
    }

    private static class FailedDeliveryException extends RuntimeException {

        FailedDeliveryException(String mensaje) {
            super(mensaje);
        }
    }
}
