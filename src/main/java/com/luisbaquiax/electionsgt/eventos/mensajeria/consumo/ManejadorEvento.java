package com.luisbaquiax.electionsgt.eventos.mensajeria.consumo;

import com.luisbaquiax.electionsgt.eventos.contrato.SobreEvento;
import com.luisbaquiax.electionsgt.eventos.contrato.TipoEvento;

/**
 * Lo implementa el servicio por cada evento que consume y lo registra como bean. La librería crea
 * la cola, los enlaces, la DLQ y el listener a partir de los manejadores.
 *
 * <p>{@link #manejar} corre en la transacción que ya registró el evento en
 * {@code processed_event}: si lanza una excepción, ambos se revierten. No debe llamar a otros
 * servicios ni a proveedores externos.
 */
public interface ManejadorEvento<T> {

    TipoEvento<T> tipo();

    void manejar(SobreEvento<T> evento);
}
