package com.pedidos360.carrito.service;

import com.pedidos360.carrito.dto.PedidoCreadoEvent;
import org.springframework.stereotype.Service;

/**
 * Arma el aviso que se envia al cliente cuando su pedido queda confirmado.
 * Logica de negocio pura: no sabe que se ejecuta a partir de un mensaje de RabbitMQ.
 * (El "envio" se simula registrandolo en el log; en produccion seria un correo o push.)
 */
@Service
public class NotificacionService {

    public String armarAviso(PedidoCreadoEvent pedido) {
        if (pedido.items() == null || pedido.items().isEmpty()) {
            throw new IllegalArgumentException("El pedido " + pedido.pedidoId() + " no tiene productos");
        }
        int unidades = pedido.items().stream().mapToInt(PedidoCreadoEvent.Item::cantidad).sum();
        String numero = pedido.pedidoId().length() > 8 ? pedido.pedidoId().substring(0, 8) : pedido.pedidoId();
        String total = pedido.total() == null ? "" : String.format(" por $%.0f", pedido.total());
        return String.format("Hola %s, tu pedido #%s (%d producto%s)%s fue confirmado y ya esta en preparacion.",
                pedido.usuarioId(), numero, unidades, unidades == 1 ? "" : "s", total);
    }
}
