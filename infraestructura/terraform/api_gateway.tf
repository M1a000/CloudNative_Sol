# =============================================================================
# API Manager: AWS API Gateway (HTTP API) delante de los 4 microservicios.
#
# El frontend llama a UNA sola URL (https://<id>.execute-api.us-east-1.amazonaws.com)
# y el gateway enruta segun el prefijo de la ruta:
#
#   /api/productos/**  -> productos-catalogo :8081
#   /api/carrito/**    -> venta-carrito      :8082
#   /api/rabbitmq/**   -> rabbitmq-admin     :8083
#   /api/kafka/**      -> kafka-admin        :8084
#
# Seguridad en dos capas (defensa en profundidad):
#   1. Authorizer JWT del gateway: valida firma, issuer (Entra ID v2.0), audience y
#      expiracion del token ANTES de llegar a la EC2. Sin token valido -> 401 del gateway.
#   2. Cada microservicio vuelve a validar el JWT con Spring Security.
# Rutas publicas (sin authorizer): GET .../ping (monitoreo) y OPTIONS (preflight CORS,
# que el navegador envia sin token). El CORS lo siguen respondiendo los microservicios.
#
# Integracion HTTP_PROXY: el gateway reenvia metodo, ruta, query string y cabeceras
# (incluida Authorization con el JWT de Azure AD).
# =============================================================================

# Rangos de IP publicados por AWS desde los que API Gateway se conecta a los backends.
# El security group abre los puertos de los microservicios SOLO a estos rangos.
data "aws_ip_ranges" "api_gateway" {
  regions  = [var.aws_region]
  services = ["api_gateway"]
}

locals {
  # prefijo de la API -> puerto del microservicio en la EC2
  servicios_api = {
    productos = 8081
    carrito   = 8082
    rabbitmq  = 8083
    kafka     = 8084
  }

  ip_backend = aws_instance.servidor_infraestructura.public_ip

  # Servicios con endpoint de salud publico (permitAll en su SecurityConfig)
  servicios_con_ping = ["productos", "carrito"]

  # Por servicio: la base (/api/productos) y todo lo que cuelga de ella (/api/productos/...),
  # protegidas con JWT; mas sus OPTIONS (preflight CORS) publicas. En HTTP API una ruta con
  # metodo concreto (OPTIONS, GET .../ping) tiene prioridad sobre ANY y sobre {proxy+}.
  rutas_api = merge(
    { for nombre, puerto in local.servicios_api : "${nombre}-base" => {
      ruta    = "ANY /api/${nombre}"
      uri     = "http://${local.ip_backend}:${puerto}/api/${nombre}"
      publica = false
    } },
    { for nombre, puerto in local.servicios_api : "${nombre}-proxy" => {
      ruta    = "ANY /api/${nombre}/{proxy+}"
      uri     = "http://${local.ip_backend}:${puerto}/api/${nombre}/{proxy}"
      publica = false
    } },
    { for nombre, puerto in local.servicios_api : "${nombre}-options-base" => {
      ruta    = "OPTIONS /api/${nombre}"
      uri     = "http://${local.ip_backend}:${puerto}/api/${nombre}"
      publica = true
    } },
    { for nombre, puerto in local.servicios_api : "${nombre}-options-proxy" => {
      ruta    = "OPTIONS /api/${nombre}/{proxy+}"
      uri     = "http://${local.ip_backend}:${puerto}/api/${nombre}/{proxy}"
      publica = true
    } },
    { for nombre in local.servicios_con_ping : "${nombre}-ping" => {
      ruta    = "GET /api/${nombre}/ping"
      uri     = "http://${local.ip_backend}:${local.servicios_api[nombre]}/api/${nombre}/ping"
      publica = true
    } }
  )
}

# Authorizer JWT: el gateway descarga las claves publicas de Entra ID (JWKS, a partir del
# issuer) y rechaza con 401 cualquier token mal firmado, vencido, de otro tenant o de otra app.
resource "aws_apigatewayv2_authorizer" "entra_id" {
  api_id           = aws_apigatewayv2_api.api.id
  name             = "${var.proyecto}-entra-id-jwt"
  authorizer_type  = "JWT"
  identity_sources = ["$request.header.Authorization"]

  jwt_configuration {
    issuer = "https://login.microsoftonline.com/${var.azure_tenant_id}/v2.0"
    # Los tokens v2.0 traen aud = client ID; se acepta tambien el Application ID URI
    audience = [var.azure_client_id, "api://${var.azure_client_id}"]
  }
}

resource "aws_apigatewayv2_api" "api" {
  name          = "${var.proyecto}-api"
  protocol_type = "HTTP"
  description   = "API Manager de Pedidos360: enruta el frontend hacia los microservicios de la EC2"

  tags = {
    Name = "${var.proyecto}-api"
  }
}

resource "aws_apigatewayv2_integration" "servicios" {
  for_each = local.rutas_api

  api_id               = aws_apigatewayv2_api.api.id
  integration_type     = "HTTP_PROXY"
  integration_method   = "ANY"
  integration_uri      = each.value.uri
  timeout_milliseconds = 29000
}

resource "aws_apigatewayv2_route" "servicios" {
  for_each = local.rutas_api

  api_id    = aws_apigatewayv2_api.api.id
  route_key = each.value.ruta
  target    = "integrations/${aws_apigatewayv2_integration.servicios[each.key].id}"

  authorization_type = each.value.publica ? "NONE" : "JWT"
  authorizer_id      = each.value.publica ? null : aws_apigatewayv2_authorizer.entra_id.id
}

# Stage $default con despliegue automatico: la URL queda sin sufijo de stage
resource "aws_apigatewayv2_stage" "default" {
  api_id      = aws_apigatewayv2_api.api.id
  name        = "$default"
  auto_deploy = true

  default_route_settings {
    throttling_burst_limit = 100
    throttling_rate_limit  = 50
  }
}

output "api_gateway_url" {
  description = "URL del API Manager. Va en catalogoUrl y carritoUrl de front-app/src/environments/"
  value       = aws_apigatewayv2_stage.default.invoke_url
}
