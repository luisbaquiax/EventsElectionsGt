package com.luisbaquiax.electionsgt.eventos.mensajeria.rabbit;

/** Nombres de los exchanges y las colas. */
public final class TopologiaEventos {

    /** Exchange topic por el que viajan todos los eventos. */
    public static final String EXCHANGE = "electionsgt.eventos";

    /** Exchange direct de los mensajes fallidos. */
    public static final String EXCHANGE_FALLIDOS = "electionsgt.eventos.dlx";

    private TopologiaEventos() {
    }

    /** {@code voting.padron.q}: lo que {@code voting} consume de {@code padron}. */
    public static String cola(String consumidor, String productor) {
        return consumidor + "." + productor + ".q";
    }

    /** {@code voting.padron.dlq}. */
    public static String colaFallidos(String consumidor, String productor) {
        return consumidor + "." + productor + ".dlq";
    }
}
