package com.luisbaquiax.electionsgt.eventos.contrato;

import java.time.Instant;
import java.util.UUID;

/**
 * Sobre común de todo evento. Solo cambian los {@code datos}.
 *
 * @param idEvento          identificador único; con él se descartan los duplicados
 * @param tipoEvento        nombre del evento, por ejemplo {@code EleccionCerrada}
 * @param versionEvento     versión del contrato
 * @param ocurridoEn        cuándo ocurrió el cambio de negocio
 * @param servicioProductor servicio que lo publicó
 * @param idAgregado        id de la entidad a la que pertenece
 * @param traceId           traza de la petición original; nulo si no la hubo
 * @param datos             datos del evento
 */
public record SobreEvento<T>(
        UUID idEvento,
        String tipoEvento,
        int versionEvento,
        Instant ocurridoEn,
        String servicioProductor,
        String idAgregado,
        String traceId,
        T datos) {

    /** Omite los datos para que no lleguen a los logs: pueden incluir el CUI o el correo. */
    @Override
    public String toString() {
        return "SobreEvento[idEvento=" + idEvento + ", tipoEvento=" + tipoEvento + "]";
    }
}
