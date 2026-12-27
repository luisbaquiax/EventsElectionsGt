package com.luisbaquiax.electionsgt.eventos.mensajeria.consumo;

import com.luisbaquiax.electionsgt.eventos.configuracion.PropiedadesEventos;
import com.luisbaquiax.electionsgt.eventos.contexto.ContextoTraza;
import com.luisbaquiax.electionsgt.eventos.contrato.ConvertidorEventos;
import com.luisbaquiax.electionsgt.eventos.contrato.SobreEvento;
import com.luisbaquiax.electionsgt.eventos.mensajeria.excepciones.InvalidEventException;
import com.luisbaquiax.electionsgt.eventos.mensajeria.excepciones.NonRecoverableEventException;
import com.luisbaquiax.electionsgt.eventos.mensajeria.rabbit.TopologiaEventos;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.JsonNode;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Recibe el mensaje, descarta duplicados y llama al {@link ManejadorEvento}, todo en una
 * transacción: el registro en {@code processed_event} y el efecto se confirman juntos.
 *
 * <ul>
 *   <li>Mensaje inválido o {@link NonRecoverableEventException}: directo a la DLQ.
 *   <li>Cualquier otra excepción: se reintenta con espera creciente y, al agotarse, va a la DLQ.
 * </ul>
 */
public class DespachadorEventos {

    private static final Logger LOG = LoggerFactory.getLogger(DespachadorEventos.class);

    private final Map<String, ManejadorEvento<?>> manejadores = new HashMap<>();
    private final ConvertidorEventos convertidor;
    private final JdbcClient jdbc;
    private final TransactionTemplate transacciones;
    private final RabbitTemplate rabbit;
    private final PropiedadesEventos propiedades;

    public DespachadorEventos(
            List<ManejadorEvento<?>> manejadores,
            ConvertidorEventos convertidor,
            JdbcClient jdbc,
            TransactionTemplate transacciones,
            RabbitTemplate rabbit,
            PropiedadesEventos propiedades) {

        for (ManejadorEvento<?> manejador : manejadores)
            if (this.manejadores.put(manejador.tipo().nombre(), manejador) != null)
                throw new IllegalStateException(
                        "Hay dos manejadores para " + manejador.tipo().nombre());
        this.convertidor = convertidor;
        this.jdbc = jdbc;
        this.transacciones = transacciones;
        this.rabbit = rabbit;
        this.propiedades = propiedades;
    }

    /** @param cola de dónde viene el mensaje, para enviarlo a su DLQ si hace falta */
    public void despachar(String cola, Message mensaje) {
        try {
            SobreEvento<JsonNode> sobre = convertidor.leerSobre(mensaje.getBody());
            ManejadorEvento<?> manejador = manejadores.get(sobre.tipoEvento());
            if (manejador == null)
                throw new InvalidEventException("Evento sin manejador: " + sobre.tipoEvento());
            ContextoTraza.fijar(sobre.traceId());
            procesar(sobre, manejador);
        } catch (InvalidEventException | NonRecoverableEventException ex) {
            enviarAFallidos(cola, mensaje, ex.getMessage());
        } finally {
            ContextoTraza.limpiar();
        }
    }

    private <T> void procesar(SobreEvento<JsonNode> sobre, ManejadorEvento<T> manejador) {
        SobreEvento<T> evento = convertidor.interpretar(sobre, manejador.tipo());
        transacciones.executeWithoutResult(estado -> {
            if (registrarProcesado(evento.idEvento()))
                manejador.manejar(evento);
            else
                LOG.info("Evento {} ({}) duplicado: se ignora",
                        evento.idEvento(), evento.tipoEvento());
        });
    }

    /** Falso si ya se había procesado. */
    private boolean registrarProcesado(UUID idEvento) {
        return jdbc.sql("""
                        INSERT INTO %s (event_id, consumer)
                        VALUES (:id, :consumidor)
                        ON CONFLICT DO NOTHING
                        """.formatted(propiedades.tablaProcesados()))
                .param("id", idEvento)
                .param("consumidor", propiedades.servicio())
                .update() == 1;
    }

    private void enviarAFallidos(String cola, Message original, String motivo) {
        LOG.error("Mensaje enviado a la DLQ de {}: {}", cola, motivo);
        Message copia = MessageBuilder.fromMessage(original)
                .setHeader("x-motivo-fallo", motivo)
                .build();
        rabbit.send(TopologiaEventos.EXCHANGE_FALLIDOS, cola, copia);
    }
}
