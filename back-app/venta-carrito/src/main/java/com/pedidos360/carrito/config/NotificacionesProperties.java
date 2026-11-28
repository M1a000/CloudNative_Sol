package com.pedidos360.carrito.config;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * Topologia del caso de uso NOTIFICACIONES (prefijo pedidos360.rabbitmq.notificaciones).
 *
 * @param exchange      exchange de tipo TOPIC donde llegan los eventos a notificar
 * @param patronBinding patron con comodines que enlaza la cola al exchange topic (ej. "pedido.#")
 * @param cola          cola de trabajo con su DLQ
 */
@Validated
@ConfigurationProperties(prefix = "pedidos360.rabbitmq.notificaciones")
public record NotificacionesProperties(
        @NotBlank String exchange,
        @NotBlank String patronBinding,
        @Valid @NotNull RabbitMQProperties.ColaConDlq cola) {
}
