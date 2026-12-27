package com.luisbaquiax.electionsgt.eventos.configuracion;

import com.luisbaquiax.electionsgt.eventos.contrato.ConvertidorEventos;
import com.luisbaquiax.electionsgt.eventos.contrato.TipoEvento;
import com.luisbaquiax.electionsgt.eventos.mensajeria.consumo.DespachadorEventos;
import com.luisbaquiax.electionsgt.eventos.mensajeria.consumo.ManejadorEvento;
import com.luisbaquiax.electionsgt.eventos.mensajeria.publicacion.PublicadorOutbox;
import com.luisbaquiax.electionsgt.eventos.mensajeria.publicacion.RegistroOutbox;
import com.luisbaquiax.electionsgt.eventos.mensajeria.rabbit.TopologiaEventos;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.Declarable;
import org.springframework.amqp.core.Declarables;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.amqp.rabbit.annotation.EnableRabbit;
import org.springframework.amqp.rabbit.annotation.RabbitListenerConfigurer;
import org.springframework.amqp.rabbit.config.SimpleRabbitListenerEndpoint;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBooleanProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.PropertySource;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static java.util.stream.Collectors.groupingBy;
import static java.util.stream.Collectors.toList;

/**
 * Beans de la librería. Los valores por defecto están en {@code eventos-elections.properties} y
 * cualquier servicio puede cambiarlos en su {@code application.properties}.
 */
@Configuration(proxyBeanMethods = false)
@PropertySource("classpath:eventos-elections.properties")
@EnableConfigurationProperties(PropiedadesEventos.class)
@EnableScheduling
@EnableRabbit
class ConfiguracionEventos {

    @Bean
    ConvertidorEventos convertidorEventos() {
        return new ConvertidorEventos();
    }

    @Bean
    @ConditionalOnBooleanProperty("eventos.outbox.habilitado")
    RegistroOutbox registroOutbox(
            JdbcClient jdbc,
            ConvertidorEventos convertidor,
            PropiedadesEventos propiedades) {

        return new RegistroOutbox(jdbc, convertidor, propiedades);
    }

    @Bean
    @ConditionalOnBooleanProperty("eventos.outbox.habilitado")
    PublicadorOutbox publicadorOutbox(
            JdbcClient jdbc,
            RabbitTemplate rabbit,
            ConvertidorEventos convertidor,
            PlatformTransactionManager transacciones,
            PropiedadesEventos propiedades) {

        return new PublicadorOutbox(
                jdbc,
                rabbit,
                convertidor,
                new TransactionTemplate(transacciones),
                propiedades);
    }

    @Bean
    DespachadorEventos despachadorEventos(
            ObjectProvider<ManejadorEvento<?>> manejadores,
            ConvertidorEventos convertidor,
            JdbcClient jdbc,
            PlatformTransactionManager transacciones,
            RabbitTemplate rabbit,
            PropiedadesEventos propiedades) {

        return new DespachadorEventos(
                manejadores.stream().toList(),
                convertidor,
                jdbc,
                new TransactionTemplate(transacciones),
                rabbit,
                propiedades);
    }

    /** Una cola y una DLQ por productor, enlazadas solo a los eventos que tienen manejador. */
    @Bean
    Declarables topologiaEventos(
            ObjectProvider<ManejadorEvento<?>> manejadores,
            PropiedadesEventos propiedades) {

        TopicExchange exchange = new TopicExchange(TopologiaEventos.EXCHANGE);
        DirectExchange fallidos = new DirectExchange(TopologiaEventos.EXCHANGE_FALLIDOS);
        List<Declarable> declarables = new ArrayList<>(List.of(exchange, fallidos));

        agrupar(manejadores).forEach((productor, tipos) -> {
            String nombre = TopologiaEventos.cola(propiedades.servicio(), productor);
            Queue cola = QueueBuilder.durable(nombre)
                    .deadLetterExchange(TopologiaEventos.EXCHANGE_FALLIDOS)
                    .deadLetterRoutingKey(nombre)
                    .build();
            Queue colaFallidos = QueueBuilder
                    .durable(TopologiaEventos.colaFallidos(propiedades.servicio(), productor))
                    .build();
            Binding enlaceFallidos = BindingBuilder.bind(colaFallidos).to(fallidos).with(nombre);
            declarables.addAll(List.of(cola, colaFallidos, enlaceFallidos));
            for (TipoEvento<?> tipo : tipos)
                declarables.add(BindingBuilder.bind(cola).to(exchange).with(tipo.llaveRuteo()));
        });
        return new Declarables(declarables);
    }

    /** Un listener por cola: los servicios no escriben {@code @RabbitListener}. */
    @Bean
    RabbitListenerConfigurer listenersEventos(
            ObjectProvider<ManejadorEvento<?>> manejadores,
            DespachadorEventos despachador,
            PropiedadesEventos propiedades) {

        return registro -> agrupar(manejadores).keySet().forEach(productor -> {
            String cola = TopologiaEventos.cola(propiedades.servicio(), productor);
            SimpleRabbitListenerEndpoint endpoint = new SimpleRabbitListenerEndpoint();
            endpoint.setId("eventos-" + cola);
            endpoint.setQueueNames(cola);
            endpoint.setMessageListener(mensaje -> despachador.despachar(cola, mensaje));
            registro.registerEndpoint(endpoint);
        });
    }

    private static Map<String, List<TipoEvento<?>>> agrupar(
            ObjectProvider<ManejadorEvento<?>> manejadores) {

        return manejadores.stream()
                .<TipoEvento<?>>map(ManejadorEvento::tipo)
                .collect(groupingBy(TipoEvento::productor, TreeMap::new, toList()));
    }
}
