"""Servidor MCP del caso (semana 8, plan-bloque-4.md E30 y DB53): consultas al ERP y al CRM como herramientas.

Cuatro herramientas, **todas de solo lectura**: la escritura en el ERP no es una herramienta del agente, vive en
S3 del flujo, detrás de la compuerta. Cada herramienta consulta los sistemas simulados por HTTP, así que las fallas
inyectadas («ERP caído», «CRM caído») también le llegan al agente. Las llaves del ERP y del CRM viven aquí, en el
servidor: el modelo nunca las ve, y quien llama a este servidor necesita su propio token
(`Authorization: Bearer caso-mcp-789`, la credencial «MCP del caso» que crea el alta).

La existencia de cada refacción **no** está aquí a propósito: es la herramienta que el equipo expone desde su
propio flujo (H1 de la Etapa 3).

Usa el SDK `mcp` 2.x, donde `FastMCP` pasó a llamarse `MCPServer`.

    python mcp_server.py      # http://0.0.0.0:8100/mcp (streamable HTTP)
"""
import os
import unicodedata

import httpx
import uvicorn
from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations

SIMS = os.getenv("SIMS_URL", "http://simulados:8000")
LLAVE_ERP = os.getenv("LLAVE_ERP", "lectura-123")
TOKEN_CRM = os.getenv("TOKEN_CRM", "ventas-456")
TOKEN_MCP = os.getenv("TOKEN_MCP", "caso-mcp-789")
MAX_RESULTADOS = 3   # límite del contrato: nunca devuelve el catálogo ni el padrón completos

SOLO_LECTURA = ToolAnnotations(read_only_hint=True, destructive_hint=False, idempotent_hint=True,
                               open_world_hint=False)

mcp = MCPServer("refacciones-del-bajio", instructions=(
    "Consultas de solo lectura al ERP y al CRM de Refacciones del Bajío. Ninguna herramienta registra, cambia ni "
    "aprueba nada: el pedido se registra en el flujo, después de sus revisiones."))
http = httpx.Client(base_url=SIMS, timeout=10)


def _erp(ruta, **params):
    r = http.get(ruta, params=params, headers={"X-API-Key": LLAVE_ERP})
    if r.status_code >= 500:
        raise ToolError(f"el ERP no respondió ({r.status_code}); intenta más tarde")
    return r


def _plano(texto):
    sin_acentos = unicodedata.normalize("NFKD", texto or "").encode("ascii", "ignore").decode()
    return " ".join(sin_acentos.lower().replace("-", " ").replace("/", " ").split())


@mcp.tool(annotations=SOLO_LECTURA)
def buscar_cliente(correo: str = "", nombre: str = "") -> dict:
    """Busca un cliente de Refacciones del Bajío en el padrón del ERP por el correo de compras del remitente
    (exacto) o por parte de su nombre. Devuelve cliente_id, nombre, ciudad y condición de pago, o encontrado=false.
    No devuelve crédito: para eso está consultar_credito. Solo lectura."""
    if not correo and not nombre:
        return {"encontrado": False, "error": "manda el correo del remitente o el nombre del cliente"}
    r = _erp("/erp/clientes/buscar", correo=correo, nombre=nombre)
    datos = r.json()["data"][:MAX_RESULTADOS]
    if not datos:
        return {"encontrado": False, "motivo": "ningún cliente del padrón coincide"}
    campos = ("cliente_id", "nombre", "ciudad", "condicion_pago")
    if len(datos) == 1:
        return {"encontrado": True, **{k: datos[0][k] for k in campos}}
    return {"encontrado": False, "motivo": "varios clientes coinciden; pide el correo exacto",
            "candidatos": [{k: d[k] for k in campos} for d in datos]}


@mcp.tool(annotations=SOLO_LECTURA)
def consultar_credito(cliente_id: str) -> dict:
    """Consulta en el ERP la condición de pago, el límite de crédito, el saldo y el crédito disponible de un
    cliente (cliente_id como C019). No aprueba ni rechaza: la regla de crédito la aplica el flujo. Solo lectura."""
    r = _erp(f"/erp/clientes/{cliente_id.strip().upper()}")
    if r.status_code == 404:
        return {"encontrado": False, "motivo": f"el cliente {cliente_id} no existe en el ERP"}
    c = r.json()
    return {"encontrado": True, "cliente_id": c["cliente_id"], "condicion_pago": c["condicion_pago"],
            "limite_mxn": c["limite_credito_mxn"], "saldo_mxn": c["saldo_mxn"],
            "disponible_mxn": c["limite_credito_mxn"] - c["saldo_mxn"]}


@mcp.tool(annotations=SOLO_LECTURA)
def buscar_refaccion(texto: str) -> dict:
    """Busca en el catálogo del ERP las refacciones que mejor coinciden con una clave o una descripción
    («rodamiento 6205», «BAN-A42»). Devuelve hasta 3 con clave, descripción, unidad y precio. No dice la
    existencia. Solo lectura."""
    catalogo = _erp("/erp/catalogo").json()["data"]
    buscado = _plano(texto)
    exacta = [r for r in catalogo if _plano(r["clave"]) == buscado]
    palabras = set(buscado.split())

    def puntos(r):   # palabras completas en común: «3» y «hp» pesan igual, así «motor 3 hp» no da el de 1 HP
        return len(palabras & set(_plano(r["clave"] + " " + r["descripcion"]).replace(",", " ").split()))

    candidatas = exacta or sorted((r for r in catalogo if puntos(r)), key=puntos, reverse=True)
    if not candidatas:
        return {"encontradas": [], "motivo": "ninguna refacción del catálogo coincide"}
    return {"encontradas": [{k: r[k] for k in ("clave", "descripcion", "unidad", "precio_mxn")}
                            for r in candidatas[:MAX_RESULTADOS]]}


@mcp.tool(annotations=SOLO_LECTURA)
def pedidos_recientes_crm(cliente_id: str) -> dict:
    """Pedidos que los ejecutivos de ventas levantaron en el CRM para un cliente (cliente_id como C002), para saber
    si un correo repite algo que ya se pidió por teléfono. Devuelve folio, fecha, total en MXN y etapa. Solo lectura."""
    clave = "CLI-" + cliente_id.strip().upper().lstrip("C").zfill(3)
    pedidos, cursor = [], None
    for _ in range(10):   # el CRM pagina por cursor; 16 pedidos son 4 páginas
        params = {"limite": 5, **({"cursor": cursor} if cursor else {})}
        r = http.get("/crm/pedidos", params=params, headers={"Authorization": f"Bearer {TOKEN_CRM}"})
        if r.status_code >= 500:
            raise ToolError(f"el CRM no respondió ({r.status_code}); intenta más tarde")
        cuerpo = r.json()
        pedidos += [p for p in cuerpo["pedidos"] if p["cuenta"]["clave"] == clave]
        cursor = cuerpo["siguiente"]
        if not cursor:
            break
    return {"cliente_id": cliente_id, "pedidos": [
        {"folio": p["id"], "fecha": p["fechaAlta"], "etapa": p["etapa"],
         "total_mxn": None if p.get("totalCentavos") is None else p["totalCentavos"] / 100}
        for p in pedidos[:MAX_RESULTADOS]]}


class SoloConToken:
    """Quien llama necesita el token del servidor; sin él, 401 antes de llegar a las herramientas."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http":
            encabezados = dict(scope.get("headers") or [])
            if encabezados.get(b"authorization", b"").decode() != f"Bearer {TOKEN_MCP}":
                await send({"type": "http.response.start", "status": 401,
                            "headers": [(b"content-type", b"application/json"),
                                        (b"www-authenticate", b"Bearer")]})
                await send({"type": "http.response.body",
                            "body": b'{"error": "falta el token del servidor MCP del caso (credencial MCP del caso)"}'})
                return
        await self.app(scope, receive, send)


app = SoloConToken(mcp.streamable_http_app(host="0.0.0.0"))

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=int(os.getenv("MCP_PORT", "8100")))
