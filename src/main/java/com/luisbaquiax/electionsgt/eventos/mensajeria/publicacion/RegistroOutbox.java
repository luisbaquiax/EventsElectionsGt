package com.luisbaquiax.electionsgt.eventos.mensajeria.publicacion;

import com.luisbaquiax.electionsgt.eventos.configuracion.PropiedadesEventos;
import com.luisbaquiax.electionsgt.eventos.contexto.ContextoTraza;
import com.luisbaquiax.electionsgt.eventos.contrato.ConvertidorEventos;
import com.luisbaquiax.electionsgt.eventos.contrato.TipoEvento;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.sql.Types;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.UUID;

/**
 * Guarda el evento en {@code outbox_event} dentro de la misma transacción que el cambio de
 * negocio. {@link PublicadorOutbox} lo envía después. Así no hay cambio sin evento, ni evento de un
 * cambio que se revirtió.
 */
public class RegistroOutbox {

    private final JdbcClient jdbc;
    private final ConvertidorEventos convertidor;
    private final PropiedadesEventos propiedades;
    private final String insertar;

    public RegistroOutbox(
            JdbcClient jdbc,
            ConvertidorEventos convertidor,
            PropiedadesEventos propiedades) {

        this.jdbc = jdbc;
        this.convertidor = convertidor;
        this.propiedades = propiedades;
        this.insertar = """
                INSERT INTO %s (id, aggregate_type, aggregate_id, event_type, event_version,
                                routing_key, trace_id, payload, occurred_at)
                VALUES (:id, :agregado, :idAgregado, :tipo, :version,
                        :llave, :traza, CAST(:datos AS jsonb), :ocurridoEn)
                """.formatted(propiedades.tablaOutbox());
    }

    /**
     * @param idAgregado id de la entidad a la que pertenece el evento
     * @param ocurridoEn momento del cambio de negocio
     * @return el identificador del evento
     * @throws IllegalStateException si no hay una transacción activa o si el evento es de otro
     *                               servicio
     */
    public <T> UUID registrar(
            TipoEvento<T> tipo,
            Object idAgregado,
            Instant ocurridoEn,
            T datos) {

        if (!TransactionSynchronizationManager.isActualTransactionActive())
            throw new IllegalStateException(
                    "registrar debe llamarse dentro de la transacción del cambio de negocio");
        if (!tipo.productor().equals(propiedades.servicio()))
            throw new IllegalStateException(
                    propiedades.servicio() + " no puede publicar " + tipo.llaveRuteo());

        UUID id = UUID.randomUUID();
        jdbc.sql(insertar)
                .param("id", id)
                .param("agregado", tipo.agregado())
                .param("idAgregado", idAgregado.toString())
                .param("tipo", tipo.nombre())
                .param("version", tipo.version())
                .param("llave", tipo.llaveRuteo())
                .param("traza", ContextoTraza.actual(), Types.VARCHAR)
                .param("datos", convertidor.aJson(datos))
                .param("ocurridoEn", ocurridoEn.atOffset(ZoneOffset.UTC))
                .update();
        return id;
    }
}
