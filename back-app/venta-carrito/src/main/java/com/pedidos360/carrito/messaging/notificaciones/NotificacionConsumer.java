package com.pedidos360.carrito.messaging.notificaciones;

import com.pedidos360.carrito.dto.PedidoCreadoEvent;
import com.pedidos360.carrito.messaging.comun.ClasificadorErrores;
import com.pedidos360.carrito.messaging.comun.EjecutorConReintentos;
import com.pedidos360.carrito.messaging.comun.LectorMensajes;
import com.pedidos360.carrito.service.NotificacionService;
import com.rabbitmq.client.Channel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

import java.io.IOException;

/**
 * Dominio NOTIFICACIONES -> consume la cola enlazada al exchange TOPIC y avisa al cliente
 * que su pedido fue confirmado. Mismo contrato de confirmacion manual que TicketConsumer:
 * <pre>
 *  Aviso enviado                                    basicAck                 -> sale de la cola
 *  Mensaje invalido o pedido sin productos          basicNack(requeue=false) -> DLQ sin reintentar
 *  Error recuperable que persiste tras reintentos   basicNack(requeue=false) -> DLQ
 *  Servicio detenido en medio de un reintento       basicNack(requeue=true)  -> vuelve a la cola
 * </pre>
 */
@Component
public class NotificacionConsumer {

    private static final Logger log = LoggerFactory.getLogger(NotificacionConsumer.class);

    private final NotificacionService notificacionService;
    private final LectorMensajes lector;
    private final EjecutorConReintentos reintentos;

    public NotificacionConsumer(NotificacionService notificacionService, LectorMensajes lector,
                                EjecutorConReintentos reintentos) {
        this.notificacionService = notificacionService;
        this.lector = lector;
        this.reintentos = reintentos;
    }

    @RabbitListener(id = "notificacion-consumer",
            queues = "${pedidos360.rabbitmq.notificaciones.cola.nombre}")
    public void alRecibirPedidoCreado(Message mensaje, Channel canal) throws IOException {
        long deliveryTag = mensaje.getMessageProperties().getDeliveryTag();
        String routingKey = mensaje.getMessageProperties().getReceivedRoutingKey();

        try {
            PedidoCreadoEvent pedido = lector.leer(mensaje, PedidoCreadoEvent.class);
            log.info("[NOTIFICACION] Evento '{}' del pedido {} recibido desde el exchange topic",
                    routingKey, pedido.pedidoId());

            reintentos.ejecutar("NOTIFICACION pedido " + pedido.pedidoId(),
                    () -> log.info("[NOTIFICACION] Aviso enviado: {}", notificacionService.armarAviso(pedido)));

            canal.basicAck(deliveryTag, false);
            log.info("[NOTIFICACION] OK pedido {} -> ACK", pedido.pedidoId());

        } catch (InterruptedException e) {
            log.warn("[NOTIFICACION] Consumidor detenido durante un reintento -> NACK con requeue");
            canal.basicNack(deliveryTag, false, true);
            Thread.currentThread().interrupt();

        } catch (Exception e) {
            if (ClasificadorErrores.esNoRecuperable(e)) {
                log.error("[NOTIFICACION] Error NO recuperable: {} -> NACK sin reencolar -> DLQ. Mensaje: {}",
                        e.getMessage(), LectorMensajes.cuerpoComoTexto(mensaje));
            } else {
                log.error("[NOTIFICACION] Error recuperable que persistio tras {} intentos: {} -> NACK -> DLQ",
                        reintentos.getMaxIntentos(), e.getMessage(), e);
            }
            canal.basicNack(deliveryTag, false, false);
        }
    }
}
