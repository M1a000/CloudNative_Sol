package com.pedidos360.carrito.messaging.notificaciones;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pedidos360.carrito.messaging.comun.EjecutorConReintentos;
import com.pedidos360.carrito.messaging.comun.LectorMensajes;
import com.pedidos360.carrito.service.NotificacionService;
import com.rabbitmq.client.Channel;
import jakarta.validation.Validation;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

@ExtendWith(MockitoExtension.class)
class NotificacionConsumerTest {

    private static final long DELIVERY_TAG = 21L;

    @Mock
    private Channel canal;

    private final NotificacionService servicio = new NotificacionService();
    private NotificacionConsumer consumer;

    @BeforeEach
    void setUp() {
        LectorMensajes lector = new LectorMensajes(
                new ObjectMapper().findAndRegisterModules(),
                Validation.buildDefaultValidatorFactory().getValidator());
        consumer = new NotificacionConsumer(servicio, lector, new EjecutorConReintentos(3, 1, 1.0));
    }

    private Message mensaje(String cuerpo) {
        MessageProperties propiedades = new MessageProperties();
        propiedades.setDeliveryTag(DELIVERY_TAG);
        propiedades.setReceivedRoutingKey("pedido.creado");
        return new Message(cuerpo.getBytes(StandardCharsets.UTF_8), propiedades);
    }

    @Test
    void pedidoValidoEnviaElAvisoYHaceAck() throws Exception {
        consumer.alRecibirPedidoCreado(mensaje("""
                {"pedidoId":"144c5a6a-1111","usuarioId":"user-123","total":9980.0,
                 "items":[{"productoId":1,"nombreProducto":"Hamburguesa","cantidad":2,"precioUnitario":4990.0}]}
                """), canal);

        verify(canal).basicAck(DELIVERY_TAG, false);
        verify(canal, never()).basicNack(anyLong(), anyBoolean(), anyBoolean());
    }

    @Test
    void mensajeInvalidoVaALaDlqSinReencolar() throws Exception {
        consumer.alRecibirPedidoCreado(mensaje("hola"), canal);

        verify(canal).basicNack(DELIVERY_TAG, false, false);
        verify(canal, never()).basicAck(anyLong(), anyBoolean());
    }

    @Test
    void elAvisoIncluyeNumeroCortoUnidadesYTotal() {
        var pedido = new com.pedidos360.carrito.dto.PedidoCreadoEvent("144c5a6a-1111", "user-123",
                java.util.List.of(new com.pedidos360.carrito.dto.PedidoCreadoEvent.Item(1L, "Hamburguesa", 2, 4990.0)),
                9980.0, null);

        assertThat(servicio.armarAviso(pedido))
                .contains("user-123").contains("#144c5a6a").contains("2 productos").contains("$9980");
    }

    @Test
    void pedidoSinProductosNoGeneraAviso() {
        var pedido = new com.pedidos360.carrito.dto.PedidoCreadoEvent("P-1", "u", java.util.List.of(), 0.0, null);

        assertThatThrownBy(() -> servicio.armarAviso(pedido)).isInstanceOf(IllegalArgumentException.class);
    }
}
