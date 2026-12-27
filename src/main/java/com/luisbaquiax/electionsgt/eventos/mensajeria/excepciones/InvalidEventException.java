package com.luisbaquiax.electionsgt.eventos.mensajeria.excepciones;

/**
 * El mensaje no se puede interpretar. Va directo a la DLQ, sin reintentos.
 * El mensaje de la excepción llega a los logs: no incluir datos personales.
 */
public class InvalidEventException extends RuntimeException {

    public InvalidEventException(String mensaje) {
        super(mensaje);
    }
}
