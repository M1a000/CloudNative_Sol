package com.pedidos360.carrito.config;

import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Tercer caso de uso RabbitMQ: NOTIFICAR al cliente que su pedido fue confirmado.
 * Usa un exchange de tipo TOPIC (los otros dos son DIRECT).
 *
 * <pre>
 *  [pedidos.exchange] (direct) --"pedido.creado"--> [pedidos.notificaciones] (topic)
 *                                                          | patron "pedido.#"
 *                                                          v
 *                                              (pedidos.notificacion.queue) --> NotificacionConsumer
 *                                                          |  NACK / TTL vencido / cola llena
 *                                                          v
 *  [pedidos.dlx] --"pedidos.notificacion.dead"--> (pedidos.notificacion.dlq) --> DlqAuditoriaConsumer (log)
 * </pre>
 *
 * El exchange topic se enlaza al direct con un binding exchange-a-exchange: el productor
 * (RabbitPedidoEventPublisher) no cambia, y cualquier evento futuro "pedido.*" que se
 * enrute al topic llegara tambien a esta cola gracias al comodin "#".
 */
@Configuration
@EnableConfigurationProperties(NotificacionesProperties.class)
public class RabbitMQNotificacionesConfig {

    private final RabbitMQProperties props;
    private final NotificacionesProperties notificaciones;

    public RabbitMQNotificacionesConfig(RabbitMQProperties props, NotificacionesProperties notificaciones) {
        this.props = props;
        this.notificaciones = notificaciones;
    }

    /** Exchange TOPIC: enruta por patron de routing key (* = una palabra, # = cero o mas). */
    @Bean
    public TopicExchange notificacionesExchange() {
        return new TopicExchange(notificaciones.exchange(), true, false);
    }

    /** Binding exchange-a-exchange: los "pedido.creado" del direct tambien llegan al topic. */
    @Bean
    public Binding notificacionesDesdePedidosBinding(DirectExchange pedidosExchange) {
        return BindingBuilder.bind(notificacionesExchange())
                .to(pedidosExchange)
                .with(props.routingKeys().pedidoCreado());
    }

    @Bean
    public Queue notificacionQueue() {
        RabbitMQProperties.ColaConDlq cola = notificaciones.cola();
        return QueueBuilder.durable(cola.nombre())
                .withArgument("x-dead-letter-exchange", props.exchanges().deadLetter())
                .withArgument("x-dead-letter-routing-key", cola.dlqRoutingKey())
                .withArgument("x-message-ttl", props.retencion().ttlMensajeMs())
                .withArgument("x-max-length", props.retencion().maxMensajes())
                .build();
    }

    @Bean
    public Binding notificacionBinding() {
        return BindingBuilder.bind(notificacionQueue())
                .to(notificacionesExchange())
                .with(notificaciones.patronBinding());
    }

    /** DLQ de notificaciones: avisos que no se pudieron enviar, 24 h para analisis. */
    @Bean
    public Queue notificacionDlq() {
        return QueueBuilder.durable(notificaciones.cola().dlq())
                .withArgument("x-message-ttl", props.retencion().ttlDlqMs())
                .build();
    }

    @Bean
    public Binding notificacionDlqBinding(DirectExchange deadLetterExchange) {
        return BindingBuilder.bind(notificacionDlq())
                .to(deadLetterExchange)
                .with(notificaciones.cola().dlqRoutingKey());
    }
}
