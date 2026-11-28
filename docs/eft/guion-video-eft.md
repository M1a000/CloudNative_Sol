# Guion video EFT · Pedidos360 (DSY1107)

Duración objetivo: **9 min** (rango permitido 5–10). Cada bloque indica el indicador de la rúbrica que cubre y su peso.
Formato: **[PANTALLA]** lo que se muestra · **🎙️** lo que se dice (en lenguaje técnico, en primera persona).

> Antes de grabar (checklist al final): Start Lab, `terraform apply`, esperar 10 min, verificar Netlify, iniciar sesión una vez y dejar las pestañas abiertas en el orden del guion.

---

## 0. Introducción y arquitectura · 0:00 – 0:45

**[PANTALLA]** Diagrama de arquitectura (el mermaid de `docs/kafka/casos-de-uso-kafka.md` o una slide).

🎙️ "Hola, soy Solange y presento Pedidos360, una solución de venta de comida basada en microservicios cloud native. El frontend es Angular, publicado en Netlify. El backend son cuatro microservicios Spring Boot: `productos-catalogo`, `venta-carrito`, `rabbitmq-admin` y `kafka-admin`, desplegados con Docker Compose en una EC2 de AWS creada con Terraform. Delante de ellos hay un API Manager, AWS API Gateway, y la identidad la entrega Azure AD (Microsoft Entra ID) como IDaaS. La mensajería se divide en dos: RabbitMQ para comandos que deben procesarse una sola vez, como descontar stock o generar el ticket, y Kafka para eventos que se guardan y se pueden reprocesar, como la analítica de ventas y la sincronización de inventario."

---

## 1. Despliegue en la nube · 0:45 – 1:45
*Despliega backend y frontend en la nube (9%) · docker-compose en la nube (parte del 6% de Kafka-UI)*

**[PANTALLA]** Consola AWS → EC2 → instancia `pedidos360` en *Running* (t3.large, IP pública).

🎙️ "La infraestructura se crea con Terraform: la instancia EC2, el security group y el API Gateway. Al arrancar, la instancia clona el repositorio de GitHub, compila los microservicios y levanta todo con Docker Compose."

**[PANTALLA]** Terminal SSH a la EC2:
```bash
cd /opt/pedidos360/infraestructura
sudo docker compose ps
```

🎙️ "Aquí está la ejecución de docker-compose en la nube: 16 contenedores: los 4 microservicios, MySQL, los 3 nodos de RabbitMQ, el ensemble de 3 nodos Zookeeper, los 3 brokers Kafka y Kafka-UI. Todos en estado *healthy*. El compose principal incluye los archivos `rabbitmq-cluster.yml`, `kafka.yml` y `kafka-ui.yml`, que también uso en local."

**[PANTALLA]** Navegador: `https://pedidos360-sol.netlify.app` cargando el home.

🎙️ "El frontend está compilado en modo producción y publicado en Netlify, con HTTPS."

---

## 2. IDaaS: tenant y usuarios · 1:45 – 2:30
*Crea un tenant (6%)*

**[PANTALLA]** Portal Azure → Microsoft Entra ID → *Overview* (mostrar Tenant ID `a70c6bf7-…`).

🎙️ "Como IDaaS uso Microsoft Entra ID. Este es el tenant del proyecto."

**[PANTALLA]** Entra ID → *Users* (lista con usuarios registrados).

🎙️ "En el tenant tengo usuarios registrados que pueden iniciar sesión en la aplicación."

**[PANTALLA]** Entra ID → *App registrations* → la app (`69ceeda7-…`):
- *Authentication*: plataforma **SPA** con Redirect URI `https://pedidos360-sol.netlify.app`.
- *Expose an API*: scope `api://69ceeda7-…/access_as_user`.

🎙️ "Registré la aplicación como SPA, con la URL de Netlify como Redirect URI, y expuse una API con el scope `access_as_user`. Ese scope hace que el token emitido tenga como *audience* mi propia API, y es lo que validan el gateway y los microservicios."

---

## 3. Login OAuth 2.0 / OpenID Connect · 2:30 – 3:30
*Configura el tenant para OAuth2/OIDC y JWT (11% — el indicador más pesado)*

**[PANTALLA]** Netlify → pulsar **Iniciar sesión** → redirección a `login.microsoftonline.com` → ingresar con un usuario del tenant → vuelve a la app con el nombre en la navbar.

🎙️ "Al iniciar sesión, la librería MSAL de Angular ejecuta el flujo **Authorization Code con PKCE**, que es el recomendado para aplicaciones SPA porque no guarda ningún secreto en el navegador. OpenID Connect me entrega el `id_token` con la identidad del usuario y OAuth 2.0 el `access_token` para llamar a la API."

**[PANTALLA]** F12 → Network → una llamada a `execute-api…/api/productos` → cabecera `Authorization: Bearer eyJ…` → copiar el token y pegarlo en **jwt.ms**.

🎙️ "Cada llamada al backend lleva el JWT en la cabecera Authorization; lo agrega automáticamente el `MsalInterceptor`. Si lo decodifico se ven los claims: `iss` es mi tenant, `aud` es mi API, `scp` es `access_as_user` y `exp` la expiración."

*(Mantener el token copiado para el bloque 5.)*

---

## 4. API Manager: instancia y rutas · 3:30 – 4:30
*Crea instancia API Manager (7%) · Configura rutas al backend (9%) · Frontend consume vía API Manager (9%)*

**[PANTALLA]** Consola AWS → API Gateway → `pedidos360-api` (tipo HTTP API) → *Stages* `$default` con auto-deploy y la *Invoke URL*.

🎙️ "Este es el API Manager: un AWS API Gateway de tipo HTTP API, creado con Terraform en `api_gateway.tf`, con un stage por defecto, auto-deploy y throttling configurado."

**[PANTALLA]** *Routes*: las rutas `ANY /api/productos` y `ANY /api/productos/{proxy+}` (y lo mismo para carrito, rabbitmq, kafka), más sus `OPTIONS` y los `GET .../ping` → abrir una y mostrar su *Integration* HTTP_PROXY hacia `http://IP:8081/...`.

🎙️ "Expone los cuatro microservicios con dos rutas cada uno: la base y un `{proxy+}` que captura cualquier subruta. Cada ruta tiene una integración HTTP proxy hacia el puerto del microservicio en la EC2. Así el frontend conoce una sola URL y el gateway enruta por prefijo. Además el security group abre los puertos 8081 a 8084 solo a los rangos de IP que AWS publica para API Gateway, así que nadie puede saltarse el gateway."

**[PANTALLA]** Netlify → Network filtrado por `execute-api`: llamadas a `/api/productos`, `/api/carrito/...`, `/api/productos/mas-vendidos` con 200.

🎙️ "Desde el frontend todas las llamadas van a `execute-api.us-east-1.amazonaws.com`, es decir, pasan por el API Manager y responden 200."

---

## 5. Validación de JWT · 4:30 – 5:15
*API Manager valida JWT con el IDaaS (10%)*

**[PANTALLA]** Postman (colección `back-app/postman/Pedidos360-backend.postman_collection.json`), `GET {{gateway}}/api/productos`:
1. **Sin token** → `401 Unauthorized`.
2. **Token alterado** (cambiar un carácter de la firma) → `401`.
3. **Token válido** (el copiado en el bloque 3) → `200` con la lista de productos.

🎙️ "Ahora pruebo la validación. Sin token, el API Manager rechaza con 401. Con un token modificado la firma no coincide y también es 401. Con el token válido emitido por Entra ID, responde 200. La validación revisa la firma contra las claves públicas del tenant (JWKS), el emisor, la audiencia y la expiración."

**[PANTALLA]** Consola AWS → API Gateway → *Authorization* → authorizer `pedidos360-entra-id-jwt` (tipo JWT): *Identity source* `$request.header.Authorization`, *Issuer* `https://login.microsoftonline.com/<tenant>/v2.0`, *Audience* el client ID. Mostrar que las rutas `ANY` lo tienen asignado y las `OPTIONS` y `GET .../ping` no.

🎙️ "La primera validación la hace el propio API Manager: un authorizer JWT configurado con el emisor de mi tenant de Entra ID y la audiencia de mi aplicación. Si el token no es válido, el gateway responde 401 y la petición ni siquiera llega a la EC2. Solo el preflight de CORS y los endpoints de salud son públicos. Detrás, cada microservicio vuelve a validar el token con Spring Security: es defensa en profundidad."

> 💡 Para probar que el 401 viene del gateway: su respuesta es `{"message":"Unauthorized"}` con cabecera `www-authenticate: Bearer`; la de Spring Security no trae ese cuerpo.

*(Ojo Postman: sin espacios al final de la URL, o da 401 aunque el token sea válido.)*

---

## 6. RabbitMQ: nodos y clúster · 5:15 – 5:50
*Dos nodos (2%) · Clúster (5%)*

**[PANTALLA]** `http://IP:15672` (admin / admin123) → *Overview* → sección **Nodes**: `rabbit@rabbitmq1`, `rabbit@rabbitmq2`, `rabbit@rabbitmq3` en verde.

🎙️ "RabbitMQ corre como clúster de tres nodos, más de los dos pedidos. Se forma con peer discovery `classic_config`: los tres comparten la misma Erlang cookie y conocen la lista de miembros. Uso `pause_minority` para evitar split brain, y los microservicios reciben las direcciones de los tres nodos, así que si uno cae se reconectan a otro."

---

## 7. RabbitMQ: exchanges, colas y DLQ · 5:50 – 7:00
*Exchanges direct/topic (5%) · Tres colas (6%) · DLQ en cada cola (6%)*

**[PANTALLA]** *Exchanges*: `pedidos.exchange` (direct), `pedidos.dlx` (direct) y `pedidos.notificaciones` (**topic**) → abrir `pedidos.exchange` → *Bindings* (2 colas + el exchange topic) → abrir `pedidos.notificaciones` → binding `pedido.#`.

🎙️ "El exchange principal `pedidos.exchange` es de tipo direct: con la routing key `pedido.creado` entrega el mismo pedido a las colas de stock y de ticket. Además está enlazado, con un binding exchange a exchange, al exchange **topic** `pedidos.notificaciones`, que enruta por patrón: `pedido.#` captura cualquier evento de pedido y lo deja en la tercera cola, la de notificaciones al cliente. Así uso los dos tipos: direct para enrutamiento exacto y topic para enrutamiento por patrón. Los mensajes fallidos van al Dead Letter Exchange `pedidos.dlx`, que enruta a la DLQ correspondiente."

**[PANTALLA]** *Queues and Streams*: las 3 colas (`stock`, `ticket`, `notificacion`) con sus 3 DLQ → abrir `pedidos.stock.queue` → *Features*: `DLX`, `DLK`, `TTL`, `Lim`.

🎙️ "Tengo tres colas para tres funcionalidades: descontar stock en el catálogo, generar el ticket y notificar al cliente. Cada cola tiene su DLQ, configurada con `x-dead-letter-exchange` y `x-dead-letter-routing-key`. Un mensaje llega a la DLQ por tres motivos: rechazo con NACK, expiración del TTL de 60 segundos, o cuando la cola supera los 1000 mensajes."

**[PANTALLA]** Demostración de DLQ: *Exchanges* → `pedidos.exchange` → **Publish message** con routing key `pedido.creado`, `content_type=application/json` y el payload del producto 999:
```json
{"pedidoId":"DEMO-1","usuarioId":"demo","total":9980,
 "items":[{"productoId":999,"nombreProducto":"No existe","cantidad":2,"precioUnitario":4990}]}
```
Luego en la terminal SSH: `sudo docker logs productos-catalogo 2>&1 | tail -5`.

🎙️ "Publico un pedido con un producto que no existe. Es un error de negocio no recuperable, así que el consumidor hace NACK sin reencolar y el mensaje termina en la DLQ: el log muestra `[STOCK] Error NO recuperable -> NACK -> DLQ` y luego `[DLQ] Mensaje en cuarentena, motivo: rejected`. Los errores transitorios, como la base de datos caída, en cambio se reintentan tres veces con backoff exponencial antes de ir a la DLQ."

---

## 8. Kafka: tópicos y Kafka-UI · 7:00 – 7:50
*Dos tópicos 3×3 (9%) · Kafka-UI con docker-compose (6%)*

**[PANTALLA]** `http://IP:8090` → *Brokers*: 3 brokers online, con métricas.

🎙️ "La arquitectura Kafka se levanta con docker-compose en `kafka.yml`: un ensemble Zookeeper de tres nodos, que con quórum de dos tolera la caída de uno, y tres brokers. Kafka-UI está en `kafka-ui.yml` y lee las métricas de los brokers por JMX. Aquí están los tres brokers del clúster."

**[PANTALLA]** *Topics* → `pedidos360.ventas.confirmadas` → pestaña de particiones: **3 particiones, replication factor 3**, líder repartido e ISR de 3. Repetir con `pedidos360.inventario.actualizado`. Mostrar *Settings* (`cleanup.policy=delete` vs `compact`).

🎙️ "Tengo dos tópicos, cada uno con 3 particiones y 3 réplicas, una por broker, con `min.insync.replicas=2` y productores con `acks=all`, lo que tolera la caída de un broker sin perder mensajes. Ventas confirmadas usa `delete` con retención de 7 días, porque son hechos históricos que puedo reprocesar. Inventario usa compactación, porque solo importa el último estado de cada producto. Los tópicos los crea el contenedor `kafka-init` con un script idempotente, y además tienen su Dead Letter Topic."

**[PANTALLA]** *Consumers*: grupos `catalogo-metricas-ventas` y `carrito-sync-inventario` con lag 0.

🎙️ "Cada tópico tiene su consumer group, con tres consumidores, uno por partición."

---

## 9. Demostración end-to-end · 7:50 – 8:50
*Funcionamiento end to end vía dashboards (refuerza todos los indicadores)*

**[PANTALLA]** Netlify → catálogo → agregar 2 hamburguesas → panel del carrito → **Continuar compra** → número de pedido.

🎙️ "Ahora el flujo completo. Agrego productos y confirmo la compra. El frontend llama a `venta-carrito` a través del API Manager con mi JWT."

**[PANTALLA]** Cambiar rápido entre:
1. RabbitMQ → `pedidos.stock.queue` → *Message rates* (Last ten minutes): pico de Publish y Consumer ack.
2. Kafka-UI → `pedidos360.ventas.confirmadas` → *Messages*: el evento nuevo con su key `usuarioId`, partición y offset.
3. Netlify → **Catálogo** (stock bajó) y **Más vendidos** (sube el producto comprado).

🎙️ "En RabbitMQ se ve el pedido publicado y confirmado con ACK por los consumidores de stock, ticket y notificaciones. En Kafka-UI aparece el evento de venta confirmada, con el `usuarioId` como key para mantener el orden por cliente. Al descontar stock se publica también un evento de inventario. Y en el frontend el catálogo muestra el stock actualizado y la vista Más vendidos refleja la compra, calculada a partir del tópico de Kafka. Así queda demostrada la integración de frontend, API Manager, IDaaS, backend, RabbitMQ y Kafka."

---

## 10. Conclusión individual · 8:50 – 9:30

**[PANTALLA]** Cámara o slide final.

🎙️ (Adaptar con palabras propias:)
"Como conclusión, este proyecto me permitió construir una arquitectura distribuida completa y entender por qué cada pieza existe. Delegar la autenticación a un IDaaS con OAuth 2.0 y OpenID Connect evita manejar contraseñas y permite validar la identidad con un JWT firmado en cada capa. El API Manager da un único punto de entrada y oculta la topología interna. Aprendí la diferencia práctica entre RabbitMQ y Kafka: RabbitMQ para comandos que se consumen una vez, con ACK, reintentos y DLQ; Kafka para eventos durables que puedo reprocesar y que otros consumidores pueden sumar sin tocar al productor. Lo más difícil fue (… un desafío real: por ejemplo, la red entre API Gateway y la EC2 o la formación del clúster) y lo resolví (…). Como mejora futura, pasaría a un servicio administrado como Amazon MSK o Amazon MQ y agregaría un pipeline de CI/CD. Gracias."

---

## Brechas respecto de la rúbrica (resolver o justificar antes de grabar)

| # | Indicador | Estado actual en el repo | Qué hacer |
|---|---|---|---|
| 1 | **Tres colas** con su DLQ (6% + 6%) | ✅ Resuelto: `pedidos.notificacion.queue` + `pedidos.notificacion.dlq` (`NotificacionConsumer` en venta-carrito) | — |
| 2 | **Dos tipos de exchange** (5%) | ✅ Resuelto: `pedidos.notificaciones` es **topic** (patrón `pedido.#`) | — |
| 3 | **API Manager valida JWT** (10%) | ✅ Resuelto: `aws_apigatewayv2_authorizer` tipo JWT (issuer Entra ID v2.0, audience = client ID) en todas las rutas `ANY`; `OPTIONS` (preflight CORS) y `GET .../ping` quedan públicas | — |

Las 3 brechas están resueltas y verificadas en AWS (compra real del 28/11: stock, ticket y notificación con ACK; venta e inventario publicados en Kafka).

---

## Checklist antes de grabar

- [ ] AWS Academy: Start Lab → `credenciales.sh` → `terraform apply -var="allowed_cidr=0.0.0.0/0"` → esperar ~10 min.
- [ ] Si el Learner Lab reutilizó la EC2 de una sesión anterior (no fue creada de cero), actualizarla por SSH: `cd /opt/pedidos360 && sudo git pull && sudo bash infraestructura/desplegar.sh`.
- [ ] Si cambió la URL del API Gateway: recompilar el front (`npm run build`) y subir `dist/front-app/browser` a Netlify.
- [ ] Verificar `/api/productos/ping`, `IP:15672` (3 nodos, 3 colas + 3 DLQ, exchange topic), `IP:8090` (3 brokers, 2 tópicos + DLT), `docker compose ps` (16 contenedores, 3 Zookeeper).
- [ ] Pestañas abiertas en orden: AWS EC2 · terminal SSH · Netlify · Azure Entra ID (Overview, Users, App registration) · jwt.ms · AWS API Gateway · Postman · RabbitMQ · Kafka-UI.
- [ ] Postman con las 3 peticiones listas (sin token, token alterado, token válido).
- [ ] Payload del producto 999 copiado para el Publish message.
- [ ] Tener una compra previa hecha para que *Más vendidos* no aparezca vacío.
- [ ] Cronometrar: si pasa de 10 min, acortar bloques 1 y 8 (no la conclusión).
- [ ] Al terminar: `terraform destroy`. Subir el video (YouTube no listado / Drive) y pegar la URL en AVA.
