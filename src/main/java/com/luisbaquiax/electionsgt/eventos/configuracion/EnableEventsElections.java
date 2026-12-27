package com.luisbaquiax.electionsgt.eventos.configuracion;

import org.springframework.context.annotation.Import;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/** Activa la librería. Se coloca junto a {@code @SpringBootApplication}. */
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
@Documented
@Import(ConfiguracionEventos.class)
public @interface EnableEventsElections {
}
