"""Página de estado del entorno del curso (mapa-alineacion.md §3.1).

Prueba cada servicio desde dentro de la red de Docker y lo muestra en verde o en rojo. Es la
evidencia de la instalación de la semana 1 y el primer diagnóstico cuando algo no responde.
También prepara la instancia de n8n del alumno sin terminal (cuenta, llave de API y
credenciales de los simulados) y permite simular que el ERP se cae.

    uvicorn estado:app --host 0.0.0.0 --port 8080       # la página (servicio «estado» del compose)
    python estado.py                                    # «verificar»: lo mismo en texto
"""
import html
import json
import os
import sys
from pathlib import Path

import httpx
from fastapi import FastAPI, Form
from fastapi.responses import HTMLResponse, JSONResponse

N8N = "http://n8n:5678"
ERP = "http://erp:8000"
PASARELA = "http://pasarela:8000"
CRM = "http://crm:8000"
MODELO = "http://modelo:8000"
# Botones de la pasarela (Etapa 2, plan-bloque-2.md DB28): tipo → (parámetros de /gateway/emit, qué manda)
PAGOS = {"normal": ({}, "Pago normal", "un pago"),
         "repetido": ({"duplicate": "true"}, "Pago repetido", "el mismo pago dos veces"),
         "alterado": ({"tamper": "true"}, "Pago alterado", "un pago con el monto cambiado después de firmarlo"),
         "vencido": ({"stale": "true"}, "Pago vencido", "un pago firmado hace 10 minutos")}
LLAVE = Path(os.getenv("LLAVE_N8N", "/config/n8n-api-key"))


def alta_hecha() -> Path:
    """Junto a la llave: qué credenciales y tablas creó el alta en este n8n."""
    return LLAVE.with_name(LLAVE.name + ".alta.json")
PUERTOS = {k: os.getenv(f"PUERTO_{k.upper()}", d) for k, d in
           [("n8n", "5678"), ("prefect", "4200"), ("simulados", "8000"), ("mcp", "8100"),
            ("jupyter", "8888"), ("estado", "8080"), ("servicio", "8001")]}

# Credenciales que el alta crea en el n8n del alumno, con los nombres que usan las plantillas.
# Las de semanas posteriores (modelo) se agregan aquí en su bloque; el alta es
# idempotente y no duplica las que ya existen.
CREDENCIALES = [
    {"name": "ERP API key", "type": "httpHeaderAuth",
     "data": {"name": "X-API-Key", "value": "lectura-123"}},
    {"name": "ERP OAuth", "type": "oAuth2Api",
     "data": {"grantType": "clientCredentials", "accessTokenUrl": f"{ERP}/oauth/token",
              "clientId": "n8n-client", "clientSecret": "n8n-secret", "scope": "",
              "authentication": "body"}},
    # Etapa 2 (semana 5): el secreto con que la pasarela firma sus eventos, para el nodo Crypto
    {"name": "Secreto pasarela", "type": "crypto", "data": {"hmacSecret": "whsec_curso"}},
    # Lab 3 (semana 6): el token de lectura del CRM de ventas
    {"name": "CRM token", "type": "httpHeaderAuth",
     "data": {"name": "Authorization", "value": "Bearer ventas-456"}},
    # Semana 7: el modelo simulado, sin costo. La credencial del modelo real la crea el alumno con su llave (DB33)
    {"name": "Modelo simulado", "type": "openAiApi", "data": {"apiKey": "sim-curso", "url": "http://modelo:8000/v1"}},
    # Etapa 3 (semana 8): el token del servidor MCP del caso y el de la herramienta que expone el equipo (H1). El de
    # H1 es el mismo en todas las instancias, como las demás credenciales, para que el flujo funcione en la del equipo
    {"name": "MCP del caso", "type": "httpBearerAuth", "data": {"token": "caso-mcp-789"}},
    {"name": "Herramienta del equipo", "type": "httpBearerAuth", "data": {"token": "equipo-h1-456"}},
]
# Data Tables que el alta crea, con las columnas del contrato de la Etapa 2 (eventos ya procesados)
TABLAS = [{"name": "eventos_procesados", "columns": [{"name": "evento_id", "type": "string"},
                                                     {"name": "pedido", "type": "string"},
                                                     {"name": "monto_mxn", "type": "number"}]},
         # Etapa 3 (semana 8): el estado del agente, qué correos ya atendió el flujo y cómo terminó cada uno
         {"name": "correos_atendidos", "columns": [{"name": "correo", "type": "string"},
                                                   {"name": "cliente_id", "type": "string"},
                                                   {"name": "estado", "type": "string"},
                                                   {"name": "folio", "type": "string"}]},
         # Lab 5 (semana 9): las fechas cuya conciliación falló y esperan reproceso (DB51)
         {"name": "conciliaciones_pendientes", "columns": [{"name": "fecha", "type": "string"},
                                                           {"name": "motivo", "type": "string"},
                                                           {"name": "estado", "type": "string"}]}]
# dataTable:list y :read: el protocolo de equipo (flujos.py) reconecta las Data Tables por nombre
ALCANCES = ["workflow:create", "workflow:read", "workflow:update", "workflow:delete", "workflow:list",
            "workflow:activate", "workflow:deactivate", "execution:read", "execution:list",
            "dataTable:list", "dataTable:read"]

# (nombre, qué es, url interna de la prueba, códigos válidos, puerto para el navegador, ruta, qué hacer si falla)
SERVICIOS = [
    ("n8n", "Editor de flujos", f"{N8N}/healthz", {200}, "n8n", "/",
     "Espera un minuto después de levantar el entorno; si sigue en rojo, reinicia el servicio n8n."),
    ("Runners de n8n", "Ejecutan el código de los nodos Code", "http://runners:5680/healthz", {200}, None, None,
     "Reinicia el servicio runners; debe tener la misma versión que n8n."),
    ("Prefect", "Orquestador (módulo 4)", "http://prefect:4200/api/health", {200}, "prefect", "/",
     "Tarda más que los demás en arrancar; espera un minuto."),
    ("Sistemas simulados", "ERP, CRM, pasarela de pagos y modelo simulado", f"{ERP}/salud", {200}, "simulados", "/docs",
     "Reinicia el servicio simulados."),
    # 401 también es verde: el servidor responde y pide su token (credencial «MCP del caso»)
    ("Servidor MCP", "Herramientas del caso (módulo 3)", "http://mcp:8100/mcp", set(range(200, 500)), None, None,
     "Reinicia el servicio mcp."),
    ("JupyterLab", "Libretas y servicio en Python (contenedor workspace)", "http://workspace:8888/api", {200},
     "jupyter", "/lab", "Reinicia el servicio workspace."),
]


def revisar_servicios() -> list[dict]:
    salida = []
    with httpx.Client(timeout=3) as c:
        for nombre, que, url, validos, puerto, ruta, ayuda in SERVICIOS:
            try:
                r = c.get(url)
                ok = r.status_code in validos
                detalle = "responde" if ok else f"respondió {r.status_code}"
            except httpx.HTTPError as e:
                ok, detalle = False, f"no responde ({type(e).__name__})"
            salida.append({"nombre": nombre, "que": que, "ok": ok, "detalle": detalle,
                           "puerto": PUERTOS.get(puerto), "ruta": ruta, "ayuda": ayuda})
    return salida


def n8n_necesita_cuenta(c: httpx.Client) -> bool:
    datos = c.get(f"{N8N}/rest/settings").json()["data"]
    return bool(datos["userManagement"]["showSetupOnFirstLoad"])


def llave_valida() -> bool:
    if not LLAVE.exists():
        return False
    try:
        h = {"X-N8N-API-KEY": LLAVE.read_text().strip()}
        # una llave anterior al bloque 2 no puede leer Data Tables: se trata como vencida y el alta la renueva
        return all(httpx.get(f"{N8N}/api/v1/{ruta}", params={"limit": 1}, headers=h, timeout=5).status_code == 200
                   for ruta in ("workflows", "data-tables"))
    except httpx.HTTPError:
        return False


def revisar_n8n() -> dict:
    """¿El n8n del alumno ya tiene cuenta, llave de API y credenciales del curso?"""
    try:
        with httpx.Client(timeout=5) as c:
            cuenta = not n8n_necesita_cuenta(c)
    except (httpx.HTTPError, KeyError, ValueError):
        return {"ok": False, "cuenta": None, "llave": False, "detalle": "n8n todavía no responde"}
    llave = cuenta and llave_valida()
    faltan = credenciales_que_faltan() if llave else []
    detalle = (f"faltan credenciales nuevas del curso: {', '.join(faltan)}" if faltan else
               "listo: cuenta, llave de API y credenciales" if llave else
               "falta conectar la página con tu n8n" if cuenta else "falta crear tu cuenta de n8n")
    return {"ok": llave and not faltan, "cuenta": cuenta, "llave": llave, "faltan": faltan, "detalle": detalle}


def credenciales_que_faltan() -> list[str]:
    """Las del curso que el alta no ha creado en este n8n (las semanas nuevas agregan credenciales)."""
    try:
        hechas = set(json.loads(alta_hecha().read_text())["credenciales"])
    except (OSError, ValueError, KeyError):
        hechas = {"ERP API key", "ERP OAuth", "Secreto pasarela"}   # un alta de antes del bloque 3 no dejó la lista
    return [c["name"] for c in CREDENCIALES if c["name"] not in hechas]


def preparar_n8n(correo: str, contrasena: str, nombre: str = "", apellido: str = "") -> str:
    """Crea la cuenta (si no existe), la llave de API y las credenciales. Devuelve el resultado."""
    with httpx.Client(base_url=N8N, timeout=30) as c:
        if n8n_necesita_cuenta(c):
            r = c.post("/rest/owner/setup", json={"email": correo, "password": contrasena,
                                                  "firstName": nombre or "Alumno", "lastName": apellido or "TC5065"})
            if r.status_code >= 400:
                motivo = r.json().get("message", r.text)
                if "assword" in motivo:   # n8n responde en inglés
                    motivo = "la contraseña debe tener de 8 a 64 caracteres, al menos un número y una mayúscula"
                raise ValueError(f"n8n no aceptó la cuenta: {motivo[:200]}")
        r = c.post("/rest/login", json={"emailOrLdapLoginId": correo, "password": contrasena})
        if r.status_code == 429:   # n8n acepta 5 intentos por correo por minuto
            raise ValueError("n8n pausó los intentos con este correo; espera un minuto y vuelve a intentarlo")
        if r.status_code >= 400:
            raise ValueError("el correo o la contraseña no coinciden con tu cuenta de n8n")
        if not llave_valida():
            # n8n no admite dos llaves con la misma etiqueta: la anterior (vencida o perdida) se reemplaza
            for vieja in c.get("/rest/api-keys").json()["data"]["items"]:
                if vieja["label"] == "entorno-tc5065":
                    c.delete(f"/rest/api-keys/{vieja['id']}").raise_for_status()
            r = c.post("/rest/api-keys", json={"label": "entorno-tc5065", "expiresAt": None, "scopes": ALCANCES})
            r.raise_for_status()
            LLAVE.parent.mkdir(parents=True, exist_ok=True)
            LLAVE.write_text(r.json()["data"]["rawApiKey"])
        existentes = {x["name"] for x in c.get("/rest/credentials").json()["data"]}
        nuevas = [cred for cred in CREDENCIALES if cred["name"] not in existentes]
        for cred in nuevas:
            c.post("/rest/credentials", json=cred).raise_for_status()
        proyecto = c.get("/rest/projects/personal").json()["data"]["id"]
        datos = c.get(f"/rest/projects/{proyecto}/data-tables").json()["data"]
        hay = {t["name"] for t in (datos.get("data", []) if isinstance(datos, dict) else datos)}
        tablas = [t for t in TABLAS if t["name"] not in hay]
        for t in tablas:
            c.post(f"/rest/projects/{proyecto}/data-tables", json=t).raise_for_status()
    # Lo que ya tiene este n8n: si el curso agrega credenciales en otra semana, la página lo nota y pide el alta otra vez
    alta_hecha().write_text(json.dumps({"credenciales": sorted(existentes | {x["name"] for x in nuevas}),
                                "tablas": sorted(hay | {t["name"] for t in tablas})}, ensure_ascii=False))
    hechas = [x["name"] for x in nuevas] + [f"tabla {t['name']}" for t in tablas]
    return f"Listo. Credenciales nuevas: {', '.join(hechas) or 'ninguna (ya estaban)'}."


# Fallas del modelo (semana 7, DB39): qué hace cada una, para quien no sabe todavía qué es un 429
FALLAS_MODELO = {
    "esquema": ("Responde texto en vez de JSON", "salida que no cumple el esquema: tu contrato debe rechazarla"),
    "rango": ("Inventa una categoría", "JSON bien formado con una categoría que no existe («urgente») y confianza 1.3"),
    "tiempo": ("Tarda 30 segundos", "la respuesta llega después del tiempo de espera que le pongas al nodo"),
    "429": ("Responde 429", "«demasiadas peticiones», con Retry-After de 2 s: lo que hace un proveedor saturado"),
}
ALCANCES_FALLA = {"seguidas": ("las próximas 3 llamadas", {"llm_falla_seguidas": 3, "llm_falla_tasa": 0.0}),
                  "tasa": ("3 de cada 10 llamadas", {"llm_falla_seguidas": 0, "llm_falla_tasa": 0.3})}
SIN_FALLAS_MODELO = {"llm_falla": "", "llm_falla_seguidas": 0, "llm_falla_tasa": 0.0}
CRM_ACCIONES = {
    "intermitente": ({"crm_error_rate": 0.3, "crm_latency": 0.0}, "El CRM ahora responde 503 en 3 de cada 10 peticiones."),
    "caer": ({"crm_error_rate": 1.0, "crm_latency": 0.0}, "El CRM simulado ahora responde 503 a todo."),
    "lento": ({"crm_error_rate": 0.0, "crm_latency": 3.0}, "El CRM ahora tarda 3 segundos en cada petición."),
}
SIN_FALLAS_CRM = {"crm_error_rate": 0.0, "crm_latency": 0.0, "crm_fallas_seguidas": 0}
# Lab 5 (semana 9): fallas de la pasarela de liquidaciones, que solo tocan las liquidaciones por fecha
PASARELA_ACCIONES = {
    "intermitente": ({"pasarela_error_rate": 0.3, "pasarela_latency": 0.0, "pasarela_fallas_seguidas": 0},
                     "La pasarela de liquidaciones ahora responde 503 en 3 de cada 10 peticiones."),
    "dos": ({"pasarela_error_rate": 0.0, "pasarela_latency": 0.0, "pasarela_fallas_seguidas": 2},
            "Las próximas 2 peticiones a la pasarela de liquidaciones responden 503."),
    "lenta": ({"pasarela_error_rate": 0.0, "pasarela_latency": 15.0, "pasarela_fallas_seguidas": 0},
              "La pasarela de liquidaciones ahora tarda 15 segundos en cada petición."),
    "caer": ({"pasarela_error_rate": 1.0, "pasarela_latency": 0.0, "pasarela_fallas_seguidas": 0},
             "La pasarela de liquidaciones ahora responde 503 a todo."),
}
SIN_FALLAS_PASARELA = {"pasarela_error_rate": 0.0, "pasarela_latency": 0.0, "pasarela_fallas_seguidas": 0}


def _leer(url):
    try:
        return httpx.get(url, timeout=3).json()
    except (httpx.HTTPError, ValueError):
        return None


def ultimas_llamadas(n: int = 5) -> list[dict]:
    try:
        return httpx.get(f"{MODELO}/llm/usage", timeout=3).json()[-n:]
    except (httpx.HTTPError, ValueError):
        return []


def fallas() -> dict | None:
    try:
        return httpx.get(f"{ERP}/salud", timeout=3).json()["fallas"]
    except (httpx.HTTPError, KeyError, ValueError):
        return None


# --- Página ---------------------------------------------------------------------------------

app = FastAPI(title="Estado del entorno — TC5065", docs_url=None, redoc_url=None)

ESTILO = """
:root { --fondo:#fff; --texto:#1a1d21; --tenue:#5c6570; --borde:#dfe3e8; --ok:#1a7f37; --mal:#cf222e;
        --acento:#1f5fa9; --caja:#f6f8fa; }
@media (prefers-color-scheme: dark) { :root { --fondo:#14171a; --texto:#e6e9ec; --tenue:#9aa4ae;
        --borde:#2c3238; --ok:#3fb950; --mal:#f85149; --acento:#6fb0ef; --caja:#1c2126; } }
* { box-sizing: border-box; }
body { margin:0; background:var(--fondo); color:var(--texto);
       font:16px/1.55 -apple-system, "Segoe UI", Roboto, Arial, sans-serif; }
main { max-width: 860px; margin: 0 auto; padding: 24px 16px 48px; }
h1 { font-size: 1.5rem; margin: 0 0 4px; } h2 { font-size: 1.15rem; margin: 32px 0 8px; }
.tenue { color: var(--tenue); } a { color: var(--acento); }
.resumen { padding: 12px 16px; border-radius: 8px; border: 1px solid var(--borde); margin: 16px 0; font-weight: 600; }
.resumen.ok { border-color: var(--ok); color: var(--ok); } .resumen.mal { border-color: var(--mal); color: var(--mal); }
.tabla { width: 100%; overflow-x: auto; } table { border-collapse: collapse; width: 100%; }
th, td { text-align: left; padding: 8px; border-bottom: 1px solid var(--borde); vertical-align: top; }
.punto { display:inline-block; width:12px; height:12px; border-radius:50%; margin-right:6px; }
.punto.ok { background: var(--ok); } .punto.mal { background: var(--mal); }
form { background: var(--caja); border: 1px solid var(--borde); border-radius: 8px; padding: 16px; }
label { display:block; margin: 8px 0 2px; } input { width: 100%; max-width: 360px; padding: 8px; font-size: 1rem; }
button { margin-top: 12px; padding: 8px 14px; font-size: 1rem; cursor: pointer; }
.aviso { padding: 10px 14px; border-radius: 8px; background: var(--caja); border-left: 4px solid var(--acento); }
"""

ENLACES = """
<script>
// Construye el enlace de cada servicio desde la dirección de esta página: localhost:puerto en
// Docker local, o el mismo nombre con otro puerto en Codespaces (https://nombre-8080.app.github.dev).
document.querySelectorAll("a[data-puerto]").forEach(a => {
  const p = a.dataset.puerto, h = location.hostname, m = h.match(/^(.*)-(\\d+)(\\..*)$/);
  a.href = (m ? `${location.protocol}//${m[1]}-${p}${m[3]}` : `${location.protocol}//${h}:${p}`) + a.dataset.ruta;
});
</script>"""


def enlace(s: dict) -> str:
    if not s["puerto"]:
        return ""
    return f"<a data-puerto='{s['puerto']}' data-ruta='{s['ruta']}' target='_blank' rel='noopener'>Abrir</a>"


def resultado_pago(r: dict, tipo: str) -> str:
    ev = r["event"]
    filas = ""
    for i, d in enumerate(r["deliveries"], 1):
        llego = "no llegó" if d["status"] is None else f"tu webhook respondió {d['status']}"
        filas += (f"<tr><td>Entrega {i}</td><td>{llego}<br>"
                  f"<span class='tenue'>{html.escape(d['body'][:300])}</span></td></tr>")
    return (f"<p class='aviso'>La pasarela mandó {html.escape(PAGOS[tipo][2])}: pedido <strong>{html.escape(ev['pedido'])}</strong>, "
            f"{ev['monto_mxn']:,.2f} MXN, evento <code>{html.escape(ev['id'])}</code>, a <code>{html.escape(r['destino'])}</code>.</p>"
            f"<div class='tabla'><table><tbody>{filas}</tbody></table></div>")


def pagina(mensaje: str = "", error: str = "", webhook: str = "", pago: str = "") -> str:
    servicios, n8n, f = revisar_servicios(), revisar_n8n(), fallas()
    todo = all(s["ok"] for s in servicios) and n8n["ok"]
    if todo:
        resumen = "Todo en verde: tu entorno está listo."
    elif all(s["ok"] for s in servicios) and n8n.get("faltan"):
        resumen = ("Casi listo: el curso agregó credenciales para esta semana. Escribe el correo y la contraseña de tu "
                   "n8n en el formulario «Tu n8n» de más abajo: se agregan sin borrar nada.")
    elif all(s["ok"] for s in servicios) and n8n["cuenta"] is not None:
        # Solo falta la cuenta de n8n: es lo esperado al empezar, no una falla
        resumen = ("Casi listo: los servicios responden. Falta preparar tu n8n; llena el formulario "
                   "«Tu n8n» de más abajo." if not n8n["cuenta"] else
                   "Casi listo: los servicios responden. Falta conectar tu cuenta de n8n; escribe su correo y "
                   "contraseña en el formulario «Tu n8n» de más abajo.")
    else:
        resumen = "Hay servicios en rojo: revisa la columna de la derecha."
    filas = "".join(
        f"<tr><td><span class='punto {'ok' if s['ok'] else 'mal'}'></span>{html.escape(s['nombre'])}</td>"
        f"<td>{html.escape(s['que'])}<br><span class='tenue'>{html.escape(s['detalle'])}"
        f"{'' if s['ok'] else '. ' + html.escape(s['ayuda'])}</span></td>"
        f"<td>{enlace(s)}</td></tr>"
        for s in servicios)
    filas += (f"<tr><td><span class='punto {'ok' if n8n['ok'] else 'mal'}'></span>Tu n8n</td>"
              f"<td>Cuenta, llave de API y credenciales del curso<br><span class='tenue'>{html.escape(n8n['detalle'])}</span></td><td></td></tr>")

    if n8n["ok"]:
        alta = "<p>Tu n8n está listo. Si borras sus datos, vuelve aquí para prepararlo otra vez.</p>"
    elif n8n["cuenta"] is None:
        alta = "<p class='tenue'>Cuando n8n responda, aquí podrás preparar tu cuenta.</p>"
    else:
        nueva = not n8n["cuenta"]
        alta = (
            "<form method='post' action='/preparar'>"
            + ("<p>Crea tu cuenta de n8n. Es local: solo existe en tu entorno. La contraseña debe tener "
               "al menos 8 caracteres, un número y una mayúscula.</p>"
               "<label for='nombre'>Nombre</label><input id='nombre' name='nombre' required>"
               "<label for='apellido'>Apellido</label><input id='apellido' name='apellido' required>"
               if nueva else
               ("<p>El curso agregó credenciales nuevas (" + html.escape(", ".join(n8n["faltan"])) + "). Escribe el "
                "correo y la contraseña de tu n8n para agregarlas; lo que ya tienes no se toca.</p>" if n8n.get("faltan") else
                "<p>Tu cuenta de n8n ya existe. Escribe su correo y contraseña para conectar esta página con ella.</p>"))
            + "<label for='correo'>Correo</label><input id='correo' name='correo' type='email' required>"
            "<label for='contrasena'>Contraseña</label><input id='contrasena' name='contrasena' type='password' required>"
            f"<button type='submit'>{'Crear y preparar' if nueva else 'Agregar las credenciales' if n8n.get('faltan') else 'Conectar'}</button></form>")

    if f is None:
        erp = "<p class='tenue'>Los sistemas simulados no responden.</p>"
    else:
        caido = f.get("error_rate", 0) >= 1
        perdida = f.get("lost_response_rate", 0) >= 1
        erp = (f"<p>Estado del ERP simulado: <strong>{'caído (simulado)' if caido else 'normal'}</strong>.</p>"
               "<form method='post' action='/fallas'>"
               f"<input type='hidden' name='accion' value='{'restaurar' if caido else 'caer'}'>"
               f"<button type='submit'>{'Restaurar el ERP' if caido else 'Simular que el ERP se cae'}</button></form>"
               f"<p>Registro de pedidos: <strong>{'pierde la respuesta (simulado)' if perdida else 'normal'}</strong>. "
               "Con la respuesta perdida, el ERP registra el pedido y aun así responde 503: solo afecta a la "
               "escritura, el catálogo y los clientes siguen respondiendo.</p>"
               "<form method='post' action='/fallas'>"
               f"<input type='hidden' name='accion' value='{'restaurar' if perdida else 'perder'}'>"
               f"<button type='submit'>{'Restaurar el registro' if perdida else 'Simular que se pierde la respuesta'}</button></form>")
    if f is None:
        crm = modelo = "<p class='tenue'>Los sistemas simulados no responden.</p>"
    else:
        estado_crm = ("caído (simulado)" if f.get("crm_error_rate", 0) >= 1 else
                      "falla 3 de cada 10 peticiones (simulado)" if f.get("crm_error_rate", 0) > 0 else
                      f"lento, {f.get('crm_latency', 0):g} s por petición (simulado)" if f.get("crm_latency", 0) else "normal")
        crm = (f"<p>Estado del CRM de ventas: <strong>{estado_crm}</strong>. Solo afecta al CRM: el ERP sigue normal.</p>"
               "<form method='post' action='/crm'>"
               "<button type='submit' name='accion' value='intermitente'>Fallas intermitentes (3 de cada 10)</button> "
               "<button type='submit' name='accion' value='lento'>Lento (3 s por petición)</button> "
               "<button type='submit' name='accion' value='caer'>Simular que el CRM se cae</button> "
               "<button type='submit' name='accion' value='restaurar'>Restaurar el CRM</button></form>")
        tipo = f.get("llm_falla") or ""
        if tipo and (f.get("llm_falla_seguidas", 0) > 0 or f.get("llm_falla_tasa", 0) > 0):
            cuanto = (f"en las próximas {f['llm_falla_seguidas']} llamadas" if f.get("llm_falla_seguidas", 0) > 0
                      else f"en {f['llm_falla_tasa']:.0%} de las llamadas")
            estado_modelo = f"{FALLAS_MODELO[tipo][0].lower()} {cuanto} (simulado)"
        else:
            estado_modelo = "normal"
        llamadas = ultimas_llamadas()
        filas_llm = "".join(
            f"<tr><td>{html.escape(u.get('momento', '')[11:])}</td><td>{html.escape(str(u.get('modo')))}</td>"
            f"<td>{html.escape(str(u.get('tarea')))}</td><td>{html.escape(str(u.get('correo') or '—'))}</td>"
            f"<td>{u.get('prompt_tokens')} + {u.get('completion_tokens')}</td><td>{u.get('latencia_ms')} ms</td>"
            f"<td>{u.get('estado')}{' (falla: ' + html.escape(u['falla']) + ')' if u.get('falla') else ''}</td></tr>"
            for u in reversed(llamadas))
        modelo = (f"<p>Estado del modelo: <strong>{html.escape(estado_modelo)}</strong>. Las fallas valen para el modelo "
                  "simulado y para el modo en vivo; una falla simulada no llega a tu proveedor ni te cuesta.</p>"
                  "<form method='post' action='/modelo'><label for='alcance'>¿Cuántas llamadas?</label>"
                  "<select id='alcance' name='alcance'>"
                  + "".join(f"<option value='{k}'>{v[0]}</option>" for k, v in ALCANCES_FALLA.items()) + "</select><br>"
                  + "".join(f" <button type='submit' name='tipo' value='{k}' title='{html.escape(v[1], quote=True)}'>{v[0]}</button>"
                            for k, v in FALLAS_MODELO.items())
                  + " <button type='submit' name='tipo' value='quitar'>Quitar las fallas del modelo</button></form>"
                  "<ul class='tenue'>" + "".join(f"<li><strong>{v[0]}:</strong> {html.escape(v[1])}.</li>" for v in FALLAS_MODELO.values())
                  + "</ul>"
                  + ("<p>Últimas llamadas al modelo (tokens de entrada + salida; en el modo simulado son una estimación):</p>"
                     "<div class='tabla'><table><thead><tr><th>Hora</th><th>Modo</th><th>Tarea</th><th>Correo</th>"
                     f"<th>Tokens</th><th>Latencia</th><th>Respuesta</th></tr></thead><tbody>{filas_llm}</tbody></table></div>"
                     if llamadas else "<p class='tenue'>Todavía no hay llamadas al modelo.</p>"))
    if f is None:
        conciliacion = "<p class='tenue'>Los sistemas simulados no responden.</p>"
    else:
        estado_pas = ("caída (simulado)" if f.get("pasarela_error_rate", 0) >= 1 else
                      f"las próximas {f['pasarela_fallas_seguidas']} peticiones responden 503 (simulado)"
                      if f.get("pasarela_fallas_seguidas", 0) > 0 else
                      "falla 3 de cada 10 peticiones (simulado)" if f.get("pasarela_error_rate", 0) > 0 else
                      f"lenta, {f.get('pasarela_latency', 0):g} s por petición (simulado)"
                      if f.get("pasarela_latency", 0) else "normal")
        cont = _leer(f"{ERP}/contabilidad/conciliaciones") or {"conciliadas": [], "faltan": []}
        hechas = [c["fecha"] for c in cont["conciliadas"] if c.get("corrida") != "manual (registro)"]
        conciliacion = (f"<p>Estado de la pasarela de liquidaciones: <strong>{estado_pas}</strong>. Solo afecta a las "
                        "liquidaciones por fecha: los pagos de la Etapa 2 y el ERP siguen normales.</p>"
                        "<form method='post' action='/liquidaciones'>"
                        "<button type='submit' name='accion' value='dos'>Las próximas 2 fallan</button> "
                        "<button type='submit' name='accion' value='intermitente'>Fallas intermitentes (3 de cada 10)</button> "
                        "<button type='submit' name='accion' value='lenta'>Lenta (15 s por petición)</button> "
                        "<button type='submit' name='accion' value='caer'>Simular que la pasarela se cae</button> "
                        "<button type='submit' name='accion' value='restaurar'>Restaurar la pasarela</button></form>"
                        f"<p>Fechas que tu pipeline ya concilió en contabilidad: <strong>{', '.join(hechas) or 'ninguna'}</strong>. "
                        f"Faltan: <strong>{', '.join(cont['faltan']) or 'ninguna'}</strong>.</p>"
                        "<form method='post' action='/contabilidad'><button type='submit'>Regresar contabilidad al "
                        "24 de marzo</button></form>")
    lista_avisos = _leer(f"{ERP}/avisos") or []
    bandeja = ("".join(f"<p class='aviso'><strong>{html.escape(a['momento'][11:16])}, {html.escape(a['de'])}:</strong> "
                       f"{html.escape(a['texto'])}</p>" for a in reversed(lista_avisos[-10:]))
               + "<form method='post' action='/avisos'><button type='submit'>Borrar los avisos</button></form>"
               if lista_avisos else "<p class='tenue'>Todavía no hay avisos.</p>")
    pasarela = ("<form method='post' action='/pasarela'>"
                "<label for='webhook'>URL de tu webhook (cópiala del nodo Webhook de n8n, la de prueba o la de producción)</label>"
                f"<input id='webhook' name='webhook' required value='{html.escape(webhook, quote=True)}' "
                f"placeholder='http://localhost:{PUERTOS['n8n']}/webhook/...'>"
                + "".join(f" <button type='submit' name='tipo' value='{t}'>{v[1]}</button>" for t, v in PAGOS.items())
                + "</form>" + pago)

    simulacro = seccion_simulacro()
    incidente = seccion_incidente()
    avisos = "".join(f"<p class='aviso'>{html.escape(x)}</p>" for x in (mensaje, error) if x)
    return f"""<!doctype html><html lang="es"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1"><title>Estado del entorno</title>
<style>{ESTILO}</style></head><body><main>
<h1>Estado del entorno (TC5065)</h1>
<p class="tenue">Refacciones del Bajío. Cada servicio se prueba desde dentro de la red de Docker.</p>
{avisos}
<div class="resumen {'ok' if todo else 'mal'}">{resumen}</div>
<div class="tabla"><table><thead><tr><th>Servicio</th><th>Qué es y qué respondió</th><th></th></tr></thead>
<tbody>{filas}</tbody></table></div>
<p><a href="/">Volver a revisar</a></p>
<h2>Tu n8n</h2>{alta}
<h2>Simular fallas</h2>
<p class="tenue">Para ver qué hace tu flujo cuando el ERP no responde o cuando no sabe si su pedido quedó registrado. Vuelve a la normalidad con el mismo botón.</p>{erp}
<h2>CRM de ventas</h2>
<p class="tenue">Para ver qué hacen tu flujo y tu servicio del Lab 3 cuando el CRM falla o tarda.</p>{crm}
<h2>Modelo de lenguaje</h2>
<p class="tenue">Para probar el contrato y la ruta de respaldo de tu paso del modelo (semana 7). Elige cuántas llamadas y luego la falla.</p>{modelo}
<h2>Pasarela de pagos</h2>
<p class="tenue">Cada botón manda a tu webhook el pago del siguiente pedido confirmado del ERP, firmado como lo firma la pasarela.</p>{pasarela}
<h2>Conciliación nocturna</h2>
<p class="tenue">Para ver qué hace tu pipeline del Lab 5 cuando la pasarela de liquidaciones falla, tarda o se cae.</p>{conciliacion}
<h2>Avisos</h2>
<p class="tenue">Lo que tus flujos de alerta le avisan a una persona (Diego), lo más reciente arriba.</p>{bandeja}
<h2>Simulacro de operación</h2>
<p class="tenue">Desafío final (semana 10). Cada sobre trae una falla que no sabes cuál es; dura unos minutos y se quita sola.
Actívalo, opera tu flujo, marca cuándo lo detectaron y cuándo se recuperaron, y al final ábrelo para ver qué era.</p>{simulacro}
<h2>Cuarenta y cinco minutos</h2>
<p class="tenue">Semana 11. Sofía despliega la versión 2.4 del ERP y el portal manda pedidos de clientes a su flujo durante 45 minutos.
Operen, y si algo sale mal, decidan con lo que tienen. La página anota la hora de cada decisión. <a href="/#incidente">Actualizar</a></p>{incidente}
<h2>¿Desde dónde llamas?</h2>
<div class="tabla"><table><thead><tr><th>Si llamas desde…</th><th>usa</th></tr></thead><tbody>
<tr><td>tu navegador</td><td><code>localhost</code> y el puerto: n8n {PUERTOS['n8n']}, Prefect {PUERTOS['prefect']}, simulados {PUERTOS['simulados']}, JupyterLab {PUERTOS['jupyter']}, tu servicio del Lab 3 {PUERTOS['servicio']}</td></tr>
<tr><td>un nodo de n8n, una libreta o tu servicio en Python</td><td>el nombre del servicio: <code>http://erp:8000</code>, <code>http://crm:8000</code>, <code>http://pasarela:8000</code>, <code>http://modelo:8000/v1</code>, <code>http://n8n:5678</code>, <code>http://prefect:4200</code>, <code>http://mcp:8100</code>, <code>http://workspace:8000</code> (tu servicio)</td></tr>
</tbody></table></div>
</main>{ENLACES}</body></html>"""


def _hora(x):
    return html.escape(x[11:19]) if x else "—"


def _dura(seg):
    return "—" if seg is None else f"{seg // 60} min {seg % 60:02d} s"


def seccion_simulacro() -> str:
    sim = _leer(f"{ERP}/simulacro")
    if sim is None:
        return "<p class='tenue'>Los sistemas simulados no responden.</p>"
    activo = sim["activo"]
    filas, abiertos = "", ""
    for v in sim["sobres"]:
        n, estado = v["n"], v["estado"]
        if estado == "cerrado":
            boton = ("" if activo else f"<button type='submit' name='accion' value='activar-{n}'>Activar el sobre {n}</button>")
        elif estado == "activo":
            boton = (("" if v["detectado"] else f"<button type='submit' name='accion' value='detectado-{n}'>Ya lo detectamos</button> ")
                     + ("" if v["recuperado"] else f"<button type='submit' name='accion' value='recuperado-{n}'>Ya nos recuperamos</button> ")
                     + f"<span class='tenue'>la falla termina a las {_hora(v['termina'])}</span>")
        elif estado == "terminado":
            boton = (("" if v["detectado"] else f"<button type='submit' name='accion' value='detectado-{n}'>Ya lo detectamos</button> ")
                     + ("" if v["recuperado"] else f"<button type='submit' name='accion' value='recuperado-{n}'>Ya nos recuperamos</button> ")
                     + f"<button type='submit' name='accion' value='abrir-{n}'>Abrir el sobre</button>")
        else:
            boton = f"<strong>{html.escape(v['contenido'])}</strong>"
        nombre = {"cerrado": "cerrado", "activo": "activo: su falla está corriendo", "terminado": "la falla ya terminó",
                  "abierto": "abierto"}[estado]
        filas += (f"<tr><td style='white-space:nowrap'>Sobre {n}</td><td>{nombre}<br><span class='tenue'>activado {_hora(v['activado'])}, "
                  f"detectado {_hora(v['detectado'])} ({_dura(v['segundos_para_detectar'])}), recuperado "
                  f"{_hora(v['recuperado'])} ({_dura(v['segundos_para_recuperar'])})</span></td><td>{boton}</td></tr>")
        if estado == "abierto":
            i = v["informe"]
            datos = (f"{i['escrituras_erp']} escrituras en el ERP, {i['pedidos_duplicados']} pedidos duplicados, "
                     f"{i['reintentos_con_llave']} reintentos que la llave de idempotencia contestó sin duplicar, "
                     f"{i['respuestas_401']} respuestas 401 y {i['tokens_nuevos']} tokens nuevos; "
                     f"{i['llamadas_al_modelo']} llamadas al modelo, {i['llamadas_con_falla']} con falla; "
                     f"{i['pagos_emitidos']} pagos emitidos, {i['pagos_entregados_dos_veces']} entregados dos veces "
                     f"(la segunda entrega respondió {', '.join(i['respuestas_a_la_segunda_entrega']) or '—'}); "
                     f"{i['conciliaciones_publicadas']} conciliaciones publicadas; {i['avisos_a_una_persona']} avisos a una persona.")
            abiertos += (f"<p class='aviso'><strong>Sobre {n}. {html.escape(v['contenido'])}.</strong> "
                         f"{html.escape(v['que_paso'])}<br>Mientras duró: {html.escape(datos)}</p>")
    return (f"<form method='post' action='/simulacro'><div class='tabla'><table><thead><tr><th>Sobre</th>"
            f"<th>Estado y tiempos (cada falla dura {sim['minutos_por_sobre']:g} min)</th><th></th></tr></thead>"
            f"<tbody>{filas}</tbody></table></div></form>{abiertos}"
            "<form method='post' action='/simulacro'><button type='submit' name='accion' value='reiniciar'>"
            "Reiniciar el simulacro (cierra otra vez los cinco sobres)</button></form>"
            "<p class='tenue'>La libreta del integrador lee estos tiempos para la bitácora del simulacro.</p>")


@app.post("/simulacro", response_class=HTMLResponse)
def mover_simulacro(accion: str = Form()):
    que, _, n = accion.partition("-")
    try:
        if que == "reiniciar":
            r = httpx.post(f"{ERP}/simulacro/reiniciar", timeout=5)
        elif que == "activar":
            r = httpx.post(f"{ERP}/simulacro/{n}/activar", timeout=5)
        elif que in ("detectado", "recuperado"):
            r = httpx.post(f"{ERP}/simulacro/{n}/marcar", params={"hito": que}, timeout=5)
        elif que == "abrir":
            r = httpx.post(f"{ERP}/simulacro/{n}/abrir", timeout=5)
        else:
            return pagina(error=f"No sé hacer «{accion}».")
        if r.status_code >= 400:
            return pagina(error=f"El simulacro no lo aceptó: {r.json().get('detail', r.text)}")
    except httpx.HTTPError as e:
        return pagina(error=f"No se pudo mover el simulacro: {e}")
    aviso = {"reiniciar": "Los cinco sobres están cerrados otra vez.", "activar": f"Sobre {n} activado: operen su flujo.",
             "detectado": f"Sobre {n}: anotada la hora en que lo detectaron.",
             "recuperado": f"Sobre {n}: anotada la hora en que se recuperaron.", "abrir": f"Sobre {n} abierto."}[que]
    return pagina(mensaje=aviso)


def seccion_incidente() -> str:
    v = _leer(f"{ERP}/incidente")
    if v is None:
        return "<p class='tenue' id='incidente'>Los sistemas simulados no responden.</p>"
    e = v["estado"]
    boton = lambda accion, texto: f"<button type='submit' name='accion' value='{accion}'>{texto}</button> "
    if e == "listo":
        cuerpo = ("<p>Cuando su equipo esté listo, con el flujo del desafío publicado y alguien mirando sus avisos:</p>"
                  + "<form method='post' action='/incidente#incidente'>" + boton("empezar", "Empezar el incidente") + "</form>")
    else:
        fase = {"antes": f"Sofía está desplegando; el portal abre a las {_hora(v['abre'])}",
                "abierto": f"el portal está abierto; el incidente termina a las {_hora(v['termina'])}",
                "terminado": f"terminó a las {_hora(v['terminado'])}"}[e]
        datos = (f"Pedidos del portal: {v['pedidos_del_portal']} enviados, {v['pedidos_que_entraron']} entraron; "
                 f"escrituras en el ERP desde que empezó: {v['escrituras_en_el_erp']}")
        marcas = (f"detectado {_hora(v['detectado'])}, contenido {_hora(v['contenido'])}")
        cuerpo = f"<p><strong>{html.escape(fase)}</strong><br><span class='tenue'>{html.escape(datos)}; {marcas}</span></p>"
        if e in ("antes", "abierto"):
            opciones = "".join(f"<option value='{n}'>erp-{n}</option>" for n in range(1, v["replicas"] + 1))
            cuerpo += ("<form method='post' action='/incidente#incidente'>"
                       + ("" if v["detectado"] else boton("detectado", "Ya lo detectamos"))
                       + ("" if v["contenido"] else boton("contenido", "Lo contuvimos"))
                       + "</form><p class='tenue'>Pedirle a Sofía:</p><form method='post' action='/incidente#incidente'>"
                       + boton("revertir", "Revertir el despliegue") + boton("redesplegar", "Volver a desplegar la 2.4")
                       + boton("terminar", "Terminar el despliegue en la réplica") + f"<select name='replica'>{opciones}</select>"
                       + "</form>")
        filas = "".join(f"<tr><td>{_hora(d['momento'])}</td><td>{html.escape(d['que'])}</td><td>{html.escape(d['resultado'])}</td></tr>"
                        for d in v["decisiones"])
        cuerpo += ("<div class='tabla'><table><thead><tr><th>Hora</th><th>Decisión</th><th>Qué pasó</th></tr></thead>"
                   f"<tbody>{filas}</tbody></table></div>")
        if e == "terminado":
            i = v["informe"]
            prim = i["primer_aviso_a_una_persona"]
            lineas = [
                i["que_paso"],
                f"El primer mensaje de la bitácora del ERP fue a las {_hora(i['primer_mensaje_de_la_bitacora'])}; "
                f"el primer pedido cayó en la réplica vieja a las {_hora(i['primera_escritura_en_la_replica_vieja'])}.",
                ("El primer aviso de sus flujos a una persona: " + _hora(prim["momento"]) + ", " + prim["texto"][:120])
                if prim else "Sus flujos no le avisaron nada a una persona.",
                f"Lo marcaron detectado a las {_hora(i['detectado_segun_el_equipo'])} y contenido a las "
                f"{_hora(i['contenido_segun_el_equipo'])}. Contención medida: "
                + (f"{_hora(i['contencion_medida'])} ({i['minutos_hasta_contener']} min después de abrir el portal)."
                   if i["contencion_medida"] else "no se contuvo antes del cierre."),
                f"{i['pedidos_disparados']} pedidos se repitieron solos ({i['pedidos_cancelados']} cancelados) y generaron "
                f"{i['reposiciones_generadas']} reposiciones que nadie pidió, por {i['costo_de_las_reposiciones_mxn']:,.2f} MXN.",
                f"Del portal: {i['pedidos_del_portal']} pedidos, {i['pedidos_que_entraron']} entraron y "
                f"{i['pedidos_que_no_entraron']} no ({i['monto_que_no_entro_mxn']:,.2f} MXN).",
                "Knight Capital perdió más de 460 millones de dólares en unos 45 minutos (orden de la SEC, 2013).",
            ]
            cuerpo += "<p class='aviso'><strong>Informe del incidente.</strong> " + "<br>".join(html.escape(x) for x in lineas) + "</p>"
        cuerpo += ("<form method='post' action='/incidente#incidente'>" + boton("reiniciar", "Reiniciar el incidente (vuelve a empezar, misma réplica)")
                   + "</form><p class='tenue'>La libreta del incidente lee todo esto para la revisión en equipo.</p>")
    return f"<div id='incidente'>{cuerpo}</div>"


@app.post("/incidente", response_class=HTMLResponse)
def mover_incidente(accion: str = Form(), replica: int = Form(1)):
    rutas = {"empezar": ("/incidente/empezar", {}), "reiniciar": ("/incidente/reiniciar", {}),
             "detectado": ("/incidente/marcar", {"hito": "detectado"}), "contenido": ("/incidente/marcar", {"hito": "contenido"}),
             "revertir": ("/incidente/sofia/revertir", {}), "redesplegar": ("/incidente/sofia/redesplegar", {}),
             "terminar": ("/incidente/sofia/terminar", {"replica": replica})}
    if accion not in rutas:
        return pagina(error=f"No sé hacer «{accion}».")
    ruta, params = rutas[accion]
    try:
        r = httpx.post(f"{ERP}{ruta}", params=params, timeout=10)
        if r.status_code >= 400:
            return pagina(error=f"El incidente no lo aceptó: {r.json().get('detail', r.text)}")
    except httpx.HTTPError as e:
        return pagina(error=f"No se pudo mover el incidente: {e}")
    if accion.startswith(("revertir", "redesplegar", "terminar")):
        return pagina(mensaje="Sofía: " + r.json()["decisiones"][-1]["resultado"])
    return pagina(mensaje={"empezar": "Empezó: Sofía está desplegando la 2.4.", "reiniciar": "El incidente está listo otra vez.",
                           "detectado": "Anotada la hora en que lo detectaron.",
                           "contenido": "Anotada la hora en que creen que lo contuvieron."}[accion])


@app.get("/", response_class=HTMLResponse)
def inicio():
    return pagina()


@app.get("/api/estado")
def estado_json():
    servicios, n8n = revisar_servicios(), revisar_n8n()
    return JSONResponse({"servicios": servicios, "n8n": n8n,
                         "todo_en_verde": all(s["ok"] for s in servicios) and n8n["ok"]})


@app.post("/preparar", response_class=HTMLResponse)
def preparar(correo: str = Form(), contrasena: str = Form(), nombre: str = Form(""), apellido: str = Form("")):
    try:
        return pagina(mensaje=preparar_n8n(correo, contrasena, nombre, apellido))
    except json.JSONDecodeError:   # n8n ya responde en /healthz, pero su API todavía no (visto en el ensayo Q5)
        return pagina(error="No se pudo preparar tu n8n: todavía está arrancando. Espera un minuto y vuelve a intentarlo.")
    except (ValueError, httpx.HTTPError) as e:
        return pagina(error=f"No se pudo preparar tu n8n: {e}")


@app.post("/fallas", response_class=HTMLResponse)
def cambiar_fallas(accion: str = Form()):
    cfg, aviso = {
        "caer": ({"error_rate": 1.0}, "El ERP simulado ahora responde con error 503."),
        "perder": ({"lost_response_rate": 1.0},
                   "Ahora el ERP registra cada pedido nuevo y responde 503, como si la respuesta se perdiera."),
    }.get(accion, ({"error_rate": 0.0, "latency": 0.0, "lost_response_rate": 0.0}, "El ERP simulado volvió a la normalidad."))
    try:
        httpx.post(f"{ERP}/faults", json=cfg, timeout=3).raise_for_status()
        return pagina(mensaje=aviso)
    except httpx.HTTPError as e:
        return pagina(error=f"No se pudo cambiar el ERP: {e}")


@app.post("/crm", response_class=HTMLResponse)
def cambiar_crm(accion: str = Form()):
    cfg, aviso = CRM_ACCIONES.get(accion, (SIN_FALLAS_CRM, "El CRM simulado volvió a la normalidad."))
    try:
        httpx.post(f"{CRM}/faults", json=cfg, timeout=3).raise_for_status()
        return pagina(mensaje=aviso)
    except httpx.HTTPError as e:
        return pagina(error=f"No se pudo cambiar el CRM: {e}")


@app.post("/modelo", response_class=HTMLResponse)
def cambiar_modelo(tipo: str = Form(), alcance: str = Form("seguidas")):
    if tipo in FALLAS_MODELO and alcance in ALCANCES_FALLA:
        cfg = {"llm_falla": tipo, **ALCANCES_FALLA[alcance][1]}
        aviso = f"El modelo ahora: {FALLAS_MODELO[tipo][0].lower()}, en {ALCANCES_FALLA[alcance][0]}."
    else:
        cfg, aviso = SIN_FALLAS_MODELO, "El modelo volvió a la normalidad."
    try:
        httpx.post(f"{MODELO}/faults", json=cfg, timeout=3).raise_for_status()
        return pagina(mensaje=aviso)
    except httpx.HTTPError as e:
        return pagina(error=f"No se pudo cambiar el modelo: {e}")


@app.post("/pasarela", response_class=HTMLResponse)
def mandar_pago(webhook: str = Form(), tipo: str = Form()):
    if tipo not in PAGOS:
        return pagina(error=f"No hay un pago de tipo {tipo}.", webhook=webhook)
    try:
        r = httpx.post(f"{PASARELA}/gateway/emit", params={"target": webhook.strip(), **PAGOS[tipo][0]}, timeout=70)
        r.raise_for_status()
        return pagina(webhook=webhook, pago=resultado_pago(r.json(), tipo))
    except httpx.HTTPError as e:
        return pagina(error=f"La pasarela no pudo mandar el pago: {e}", webhook=webhook)


@app.post("/liquidaciones", response_class=HTMLResponse)
def cambiar_liquidaciones(accion: str = Form()):
    cfg, aviso = PASARELA_ACCIONES.get(accion, (SIN_FALLAS_PASARELA, "La pasarela de liquidaciones volvió a la normalidad."))
    try:
        httpx.post(f"{PASARELA}/faults", json=cfg, timeout=3).raise_for_status()
        return pagina(mensaje=aviso)
    except httpx.HTTPError as e:
        return pagina(error=f"No se pudo cambiar la pasarela: {e}")


@app.post("/contabilidad", response_class=HTMLResponse)
def reiniciar_contabilidad():
    try:
        faltan = httpx.post(f"{ERP}/contabilidad/reiniciar", timeout=3).json()["faltan"]
        return pagina(mensaje=f"Contabilidad regresó al 24 de marzo. Faltan: {', '.join(faltan)}.")
    except (httpx.HTTPError, KeyError, ValueError) as e:
        return pagina(error=f"No se pudo reiniciar contabilidad: {e}")


@app.post("/avisos", response_class=HTMLResponse)
def borrar_avisos():
    try:
        httpx.post(f"{ERP}/avisos/borrar", timeout=3).raise_for_status()
        return pagina(mensaje="Avisos borrados.")
    except httpx.HTTPError as e:
        return pagina(error=f"No se pudieron borrar los avisos: {e}")


if __name__ == "__main__":   # «verificar»
    resultados = revisar_servicios()
    n8n = revisar_n8n()
    for s in resultados:
        print(f"[{'OK' if s['ok'] else 'XX'}] {s['nombre']}: {s['detalle']}" + ("" if s["ok"] else f" — {s['ayuda']}"))
    print(f"[{'OK' if n8n['ok'] else 'XX'}] Tu n8n: {n8n['detalle']}")
    sys.exit(0 if all(s["ok"] for s in resultados) and n8n["ok"] else 1)
