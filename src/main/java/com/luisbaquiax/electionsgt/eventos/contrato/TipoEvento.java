package com.luisbaquiax.electionsgt.eventos.contrato;

import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Describe un evento. Cada servicio declara los que publica o consume, con su propia clase de
 * datos: la librería no conoce ningún evento de negocio.
 *
 * <pre>{@code
 * static final TipoEvento<CuentaRegistrada> CUENTA_REGISTRADA = new TipoEvento<>(
 *         "CuentaRegistrada", 1, "users.cuenta.registrada", CuentaRegistrada.class);
 * }</pre>
 *
 * @param nombre     nombre del evento, igual en el productor y en sus consumidores
 * @param version    versión del contrato; agregar campos opcionales no la cambia
 * @param llaveRuteo {@code {productor}.{agregado}.{acción}}, en minúsculas
 * @param datos      clase a la que se convierten los datos
 */
public record TipoEvento<T>(String nombre, int version, String llaveRuteo, Class<T> datos) {

    private static final Pattern FORMATO_LLAVE =
            Pattern.compile("[a-z0-9-]+\\.[a-z0-9-]+\\.[a-z0-9-]+");

    public TipoEvento {
        Objects.requireNonNull(datos, "datos");
        if (nombre == null || nombre.isBlank())
            throw new IllegalArgumentException("El evento necesita un nombre");
        if (version < 1)
            throw new IllegalArgumentException("La versión del evento empieza en 1");
        if (llaveRuteo == null || !FORMATO_LLAVE.matcher(llaveRuteo).matches())
            throw new IllegalArgumentException(
                    "La llave debe ser {productor}.{agregado}.{acción}: " + llaveRuteo);
    }

    /** Primer segmento de la llave: el servicio que publica. */
    public String productor() {
        return llaveRuteo.substring(0, llaveRuteo.indexOf('.'));
    }

    /** Segundo segmento de la llave: la entidad a la que pertenece el evento. */
    public String agregado() {
        return llaveRuteo.substring(llaveRuteo.indexOf('.') + 1, llaveRuteo.lastIndexOf('.'));
    }
}
