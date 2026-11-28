package com.pedidos360.carrito.config;

import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.ExchangeTypes;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.TopicExchange;

import static org.assertj.core.api.Assertions.assertThat;

/** Tercer caso de uso: exchange topic + cola de notificaciones con su DLQ. */
class RabbitMQNotificacionesConfigTest {

    private final RabbitMQProperties props = new RabbitMQProperties(
            new RabbitMQProperties.Exchanges("pedidos.exchange", "pedidos.dlx"),
            new RabbitMQProperties.RoutingKeys("pedido.creado"),
            new RabbitMQProperties.Colas(
                    new RabbitMQProperties.ColaConDlq("pedidos.ticket.queue", "pedidos.ticket.dlq", "pedidos.ticket.dead")),
            new RabbitMQProperties.Retencion(60000, 1000, 86400000),
            new RabbitMQProperties.Reintentos(3, 1000, 2.0));

    private final NotificacionesProperties notificaciones = new NotificacionesProperties(
            "pedidos.notificaciones", "pedido.#",
            new RabbitMQProperties.ColaConDlq("pedidos.notificacion.queue", "pedidos.notificacion.dlq",
                    "pedidos.notificacion.dead"));

    private final RabbitMQNotificacionesConfig config = new RabbitMQNotificacionesConfig(props, notificaciones);

    @Test
    void elExchangeDeNotificacionesEsDeTipoTopic() {
        TopicExchange exchange = config.notificacionesExchange();

        assertThat(exchange.getName()).isEqualTo("pedidos.notificaciones");
        assertThat(exchange.getType()).isEqualTo(ExchangeTypes.TOPIC);
        assertThat(exchange.isDurable()).isTrue();
    }

    @Test
    void elTopicRecibeLosPedidosCreadosDelExchangeDirect() {
        Binding binding = config.notificacionesDesdePedidosBinding(new DirectExchange("pedidos.exchange"));

        assertThat(binding.getExchange()).isEqualTo("pedidos.exchange");
        assertThat(binding.getDestination()).isEqualTo("pedidos.notificaciones");
        assertThat(binding.getDestinationType()).isEqualTo(Binding.DestinationType.EXCHANGE);
        assertThat(binding.getRoutingKey()).isEqualTo("pedido.creado");
    }

    @Test
    void laColaDeNotificacionesUsaPatronYEnviaSusFallidosALaDlq() {
        Queue cola = config.notificacionQueue();
        assertThat(cola.getName()).isEqualTo("pedidos.notificacion.queue");
        assertThat(cola.getArguments())
                .containsEntry("x-dead-letter-exchange", "pedidos.dlx")
                .containsEntry("x-dead-letter-routing-key", "pedidos.notificacion.dead")
                .containsEntry("x-message-ttl", 60000)
                .containsEntry("x-max-length", 1000);

        Binding binding = config.notificacionBinding();
        assertThat(binding.getExchange()).isEqualTo("pedidos.notificaciones");
        assertThat(binding.getRoutingKey()).isEqualTo("pedido.#");

        Binding dlq = config.notificacionDlqBinding(new DirectExchange("pedidos.dlx"));
        assertThat(dlq.getExchange()).isEqualTo("pedidos.dlx");
        assertThat(dlq.getDestination()).isEqualTo("pedidos.notificacion.dlq");
        assertThat(dlq.getRoutingKey()).isEqualTo("pedidos.notificacion.dead");
        assertThat(config.notificacionDlq().getArguments()).containsEntry("x-message-ttl", 86400000);
    }
}
