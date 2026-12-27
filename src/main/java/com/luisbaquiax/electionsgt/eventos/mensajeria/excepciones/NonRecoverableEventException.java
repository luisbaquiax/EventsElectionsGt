package com.luisbaquiax.electionsgt.eventos.mensajeria.excepciones;

/**
 * La lanza un {@code ManejadorEvento} cuando reintentar no sirve, por ejemplo si los datos incumplen
 * una regla de negocio. Se revierte la transacción y el mensaje va directo a la DLQ.
 * El mensaje de la excepción llega a los logs: no incluir datos personales.
 */
public class NonRecoverableEventException extends RuntimeException {

    public NonRecoverableEventException(String mensaje) {
        super(mensaje);
    }
}
