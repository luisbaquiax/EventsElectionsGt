package com.luisbaquiax.electionsgt.eventos.mensajeria;

import com.luisbaquiax.electionsgt.eventos.configuracion.EnableEventsElections;
import com.luisbaquiax.electionsgt.eventos.contexto.ContextoTraza;
import com.luisbaquiax.electionsgt.eventos.contrato.SobreEvento;
import com.luisbaquiax.electionsgt.eventos.contrato.TipoEvento;
import com.luisbaquiax.electionsgt.eventos.mensajeria.consumo.ManejadorEvento;
import com.luisbaquiax.electionsgt.eventos.mensajeria.excepciones.NonRecoverableEventException;
import com.luisbaquiax.electionsgt.eventos.mensajeria.publicacion.RegistroOutbox;
import org.awaitility.core.ThrowingRunnable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.rabbitmq.RabbitMQContainer;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.awaitility.Awaitility.await;

/** Recorrido completo con PostgreSQL y RabbitMQ reales. */
@SpringBootTest(properties = {
        "eventos.servicio=pruebas",
        "eventos.esquema=pruebas",
        "eventos.outbox.intervalo=100ms",
        "spring.sql.init.mode=always",
        "spring.sql.init.schema-locations=classpath:esquema.sql",
        "spring.rabbitmq.listener.simple.retry.initial-interval=20ms",
        "spring.rabbitmq.listener.simple.retry.max-interval=50ms"
})
class OutboxYConsumoTest {

    record Datos(String valor) {
    }

    private static final TipoEvento<Datos> NORMAL =
            new TipoEvento<>("Normal", 1, "pruebas.cosa.normal", Datos.class);
    private static final TipoEvento<Datos> SIN_COLA =
            new TipoEvento<>("SinCola", 1, "pruebas.cosa.sin-cola", Datos.class);
    private static final TipoEvento<Datos> AJENO =
            new TipoEvento<>("Ajeno", 1, "otro.cosa.creada", Datos.class);
    private static final String DLQ = "pruebas.pruebas.dlq";
    private static final AtomicInteger LLAMADAS = new AtomicInteger();

    @SpringBootApplication
    @EnableEventsElections
    static class Aplicacion {

        @Bean
        @ServiceConnection
        PostgreSQLContainer postgres() {
            return new PostgreSQLContainer("postgres:17-alpine");
        }

        @Bean
        @ServiceConnection
        RabbitMQContainer rabbit() {
            return new RabbitMQContainer("rabbitmq:4-management");
        }

        @Bean
        ManejadorEvento<Datos> manejador(JdbcClient jdbc) {
            return new ManejadorEvento<>() {

                @Override
                public TipoEvento<Datos> tipo() {
                    return NORMAL;
                }

                @Override
                public void manejar(SobreEvento<Datos> evento) {
                    LLAMADAS.incrementAndGet();
                    jdbc.sql("INSERT INTO pruebas.efecto VALUES (?, ?)")
                            .param(evento.datos().valor())
                            .param(ContextoTraza.actual())
                            .update();
                    if (evento.datos().valor().equals("falla"))
                        throw new IllegalStateException("Fallo transitorio");
                    if (evento.datos().valor().equals("irrecuperable"))
                        throw new NonRecoverableEventException("No tiene arreglo");
                }
            };
        }
    }

    @Autowired
    private RegistroOutbox outbox;
    @Autowired
    private JdbcClient jdbc;
    @Autowired
    private TransactionTemplate transacciones;
    @Autowired
    private RabbitTemplate rabbit;

    @BeforeEach
    void limpiar() {
        jdbc.sql("TRUNCATE pruebas.outbox_event, pruebas.processed_event, pruebas.efecto").update();
        LLAMADAS.set(0);
    }

    @Test
    void publicaElEventoYLoProcesaConSuTraza() {
        ContextoTraza.fijar("traza-1");
        UUID id = registrar(NORMAL, "ok");
        ContextoTraza.limpiar();

        esperar(() -> assertThat(contar("efecto")).isEqualTo(1));
        esperar(() -> assertThat(pendientes()).isZero());
        assertThat(jdbc.sql("SELECT traza FROM pruebas.efecto").query(String.class).single())
                .isEqualTo("traza-1");
        assertThat(jdbc.sql("SELECT event_id FROM pruebas.processed_event")
                .query(UUID.class).single()).isEqualTo(id);
    }

    @Test
    void unEventoRepetidoNoTieneUnSegundoEfecto() {
        registrar(NORMAL, "ok");
        esperar(() -> assertThat(contar("efecto")).isEqualTo(1));
        esperar(() -> assertThat(pendientes()).isZero());

        jdbc.sql("UPDATE pruebas.outbox_event SET published_at = NULL").update();

        esperar(() -> assertThat(jdbc.sql("SELECT attempts FROM pruebas.outbox_event")
                .query(Integer.class).single()).isEqualTo(2));
        // Un segundo evento en la misma cola prueba que el repetido ya se atendió.
        registrar(NORMAL, "otro");
        esperar(() -> assertThat(contar("efecto")).isEqualTo(2));
        assertThat(LLAMADAS).hasValue(2);
    }

    @Test
    void siLaTransaccionSeRevierteNoHayEvento() {
        transacciones.executeWithoutResult(estado -> {
            outbox.registrar(NORMAL, 1L, Instant.now(), new Datos("ok"));
            estado.setRollbackOnly();
        });

        assertThat(contar("outbox_event")).isZero();
    }

    @Test
    void unFalloSeReintentaYTerminaEnLaDlqSinDejarEfecto() {
        registrar(NORMAL, "falla");

        assertThat(rabbit.receive(DLQ, 10_000)).isNotNull();
        assertThat(LLAMADAS).hasValue(5);
        assertThat(contar("efecto")).isZero();
        assertThat(contar("processed_event")).isZero();
    }

    @Test
    void unFalloIrrecuperableVaALaDlqSinReintentos() {
        registrar(NORMAL, "irrecuperable");

        assertThat(rabbit.receive(DLQ, 10_000)).isNotNull();
        assertThat(LLAMADAS).hasValue(1);
        assertThat(contar("processed_event")).isZero();
    }

    @Test
    void siNingunaColaRecibeElEventoQuedaPendiente() {
        registrar(SIN_COLA, "ok");

        esperar(() -> assertThat(jdbc.sql("SELECT last_error FROM pruebas.outbox_event")
                .query(String.class).optional()).hasValueSatisfying(
                        error -> assertThat(error).contains("Ninguna cola")));
        assertThat(pendientes()).isEqualTo(1);
    }

    @Test
    void exigeTransaccionYQueElEventoSeaPropio() {
        assertThatIllegalStateException().isThrownBy(() ->
                outbox.registrar(NORMAL, 1L, Instant.now(), new Datos("ok")));
        assertThatIllegalStateException().isThrownBy(() -> registrar(AJENO, "ok"));
    }

    private UUID registrar(TipoEvento<Datos> tipo, String valor) {
        return transacciones.execute(estado ->
                outbox.registrar(tipo, 1L, Instant.now(), new Datos(valor)));
    }

    private int contar(String tabla) {
        return jdbc.sql("SELECT count(*) FROM pruebas." + tabla).query(Integer.class).single();
    }

    private int pendientes() {
        return jdbc.sql("SELECT count(*) FROM pruebas.outbox_event WHERE published_at IS NULL")
                .query(Integer.class).single();
    }

    private static void esperar(ThrowingRunnable comprobacion) {
        await().atMost(Duration.ofSeconds(10)).untilAsserted(comprobacion);
    }
}
