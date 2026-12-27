package com.luisbaquiax.electionsgt.eventos.contexto;

import org.slf4j.MDC;

/**
 * Traza de la operación actual. El filtro HTTP de cada servicio la guarda en el MDC con esta misma
 * clave; al consumir un evento la fija la librería. Así aparece en los logs y pasa a los eventos.
 */
public final class ContextoTraza {

    public static final String CLAVE_MDC = "traceId";

    private ContextoTraza() {
    }

    /** Nulo si no hay traza. */
    public static String actual() {
        return MDC.get(CLAVE_MDC);
    }

    public static void fijar(String traceId) {
        if (traceId == null)
            MDC.remove(CLAVE_MDC);
        else
            MDC.put(CLAVE_MDC, traceId);
    }

    public static void limpiar() {
        MDC.remove(CLAVE_MDC);
    }
}
