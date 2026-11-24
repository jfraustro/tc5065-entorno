"""Prototipo de sistemas simulados para auditar la factibilidad de los laboratorios de TC5065.

ERP (paginación, 429 + Retry-After, llave de API, OAuth2 client credentials con expiración,
Idempotency-Key), pasarela de pagos (eventos firmados HMAC con marca de tiempo y duplicados),
modelo de lenguaje compatible con OpenAI (simulado sin costo o en vivo con la llave del alumno, con registro
de tokens y latencia) y fallas inyectables.
"""
import asyncio
import base64
import csv
import hashlib
import hmac
import json
import math
import os
import random
import re
import secrets
import threading
import time
import uuid
from pathlib import Path

import httpx
from fastapi import FastAPI, Header, HTTPException, Request, Response
from fastapi.responses import JSONResponse
from jsonschema import Draft202012Validator

app = FastAPI(title="Refacciones del Bajío — sistemas simulados")

API_KEYS = {"lectura-123"}
CLIENTS = {"n8n-client": "n8n-secret"}
TOKEN_TTL = 20  # segundos: corto a propósito para forzar renovación
WEBHOOK_SECRET = "whsec_curso"
RATE = {"limit": 5, "window": 10}

tokens: dict[str, float] = {}
emitidos: dict[str, float] = {}
hits: dict[str, list[float]] = {}
orders_written: dict[str, dict] = {}
idem: dict[str, dict] = {}
faults = {"error_rate": 0.0, "latency": 0.0, "lost_response_rate": 0.0,
          # Las del CRM son aparte: el Lab 3 lo hace fallar sin tumbar el ERP. crm_fallas_seguidas = las próximas
          # n peticiones responden 503 (para pruebas reproducibles); las otras dos, como las del ERP
          "crm_error_rate": 0.0, "crm_latency": 0.0, "crm_fallas_seguidas": 0}
events: list[dict] = []
entregas: list[dict] = []   # cada pago emitido y lo que respondió el webhook en cada entrega
llm_log: list[dict] = []
token_requests = {"count": 0}
# Lo que cuenta el informe de cada sobre del simulacro (semana 10): 401 por token vencido y pedidos repetidos sin llave
contadores = {"erp_401": 0, "duplicados": 0, "replays": 0, "publicaciones": 0}
_huellas: dict[str, int] = {}

# Datos del caso (prototipo-stack/datos/): clientes y catálogo del registro histórico, y el buzón.
# En el contenedor viven junto a este archivo; en el prototipo, en la carpeta hermana.
DATOS = next(d for d in (Path(__file__).parent / "datos", Path(__file__).parent.parent / "datos") if d.exists())


def _csv(nombre):
    with open(DATOS / nombre, encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


CLIENTES = {c["cliente_id"]: c for c in _csv("clientes.csv")}
CATALOGO = {r["clave"]: {**r, "precio_mxn": float(r["precio_mxn"]), "existencia": int(r["existencia"])}
            for r in _csv("catalogo.csv")}
BUZON = json.loads((DATOS / "buzon.json").read_text(encoding="utf-8"))

# 47 pedidos del registro histórico, cuatro de ellos inválidos a propósito, y el contrato publicado
# (datos/pedidos_erp.py). La paginación de las pruebas (T3) cuenta con 47.
ORDERS = json.loads((DATOS / "erp_pedidos.json").read_text(encoding="utf-8"))
ESQUEMAS = json.loads((DATOS / "erp_esquemas.json").read_text(encoding="utf-8"))
VALIDAR_NUEVO = Draft202012Validator(ESQUEMAS["pedido-nuevo"])
PAGE_SIZE_MAX = 5  # 47 pedidos = 10 páginas contra un límite de 5 peticiones cada 10 s: el 429 llega siempre
# El padrón de clientes, paginado de 20 en 20 (140 = 7 páginas: también topa el límite), para el video V7–V8;
# dos renglones rotos de formas que el Lab 2 no usa. La ficha de /erp/clientes/{id} sale de clientes.csv.
PADRON = json.loads((DATOS / "erp_clientes.json").read_text(encoding="utf-8"))
PADRON_PAGE_MAX = 20


def _fault():
    if faults["latency"]:
        time.sleep(faults["latency"])
    if random.random() < faults["error_rate"]:
        raise HTTPException(503, "falla inyectada")


@app.get("/salud")
def salud():
    """Para la página de estado: no pasa por el límite de tasa ni por las fallas inyectadas."""
    return {"ok": True, "fallas": faults}


@app.post("/faults")
def set_faults(cfg: dict):
    faults.update(cfg)
    return faults


# ---------------- ERP ----------------
@app.get("/erp/esquemas")
def esquemas():
    """El contrato publicado del ERP. No pide llave: es documentación."""
    return {"esquemas": [{"nombre": n, "titulo": e["title"], "url": f"/erp/esquemas/{n}"} for n, e in ESQUEMAS.items()]}


@app.get("/erp/esquemas/{nombre}")
def esquema(nombre: str):
    if nombre not in ESQUEMAS:
        raise HTTPException(404, f"no hay un esquema {nombre}; los publicados están en /erp/esquemas")
    return ESQUEMAS[nombre]


@app.get("/erp/orders")
def list_orders(page: int = 1, page_size: int = PAGE_SIZE_MAX, x_api_key: str | None = Header(None)):
    """Pedidos paginados. Llave en X-API-Key; page desde 1, page_size de 1 a 5; next_page es null en la
    última. Límite: 5 peticiones cada 10 s; al pasarlo responde 429 con Retry-After (segundos).
    El esquema de cada renglón está en /erp/esquemas/pedido; el ERP no garantiza que todos lo cumplan."""
    if x_api_key not in API_KEYS:
        raise HTTPException(401, "llave de API inválida")
    return _pagina(ORDERS, page, page_size, PAGE_SIZE_MAX, x_api_key, "pedidos")


def _pagina(filas, page, page_size, tope, llave, recurso):
    """Una página de una colección del ERP, con el límite de tasa de esa colección (cada una lleva su cuenta)."""
    if page < 1 or not 1 <= page_size <= tope:
        return JSONResponse({"error": f"page empieza en 1 y page_size va de 1 a {tope}",
                             "codigo": "parametro_invalido"}, status_code=422)
    now = time.time()
    clave = llave if recurso == "pedidos" else f"{llave}:{recurso}"
    h = [t for t in hits.get(clave, []) if now - t < RATE["window"]]
    if len(h) >= RATE["limit"]:
        retry = int(RATE["window"] - (now - h[0])) + 1
        return JSONResponse({"error": "rate_limited"}, status_code=429,
                            headers={"Retry-After": str(retry), "X-RateLimit-Limit": str(RATE["limit"]),
                                     "X-RateLimit-Remaining": "0"})
    h.append(now)
    hits[clave] = h
    _fault()
    start = (page - 1) * page_size
    nxt = page + 1 if start + page_size < len(filas) else None
    return JSONResponse({"data": filas[start:start + page_size], "page": page, "next_page": nxt, "total": len(filas)},
                        headers={"X-RateLimit-Limit": str(RATE["limit"]),
                                 "X-RateLimit-Remaining": str(RATE["limit"] - len(h))})


@app.get("/erp/clientes")
def padron(page: int = 1, page_size: int = PADRON_PAGE_MAX, x_api_key: str | None = Header(None)):
    """Padrón de clientes paginado. Llave en X-API-Key; page desde 1, page_size de 1 a 20; next_page es null en
    la última. Límite: 5 peticiones cada 10 s, aparte del de los pedidos; al pasarlo responde 429 con
    Retry-After (segundos). El esquema de cada renglón está en /erp/esquemas/cliente."""
    if x_api_key not in API_KEYS:
        raise HTTPException(401, "llave de API inválida")
    return _pagina(PADRON, page, page_size, PADRON_PAGE_MAX, x_api_key, "clientes")


def _llave(x_api_key):
    if x_api_key not in API_KEYS:
        raise HTTPException(401, "llave de API inválida")


@app.get("/erp/catalogo")
def catalogo(x_api_key: str | None = Header(None)):
    """Catálogo completo. Sin límite de tasa, pero sí con las fallas inyectadas («ERP caído»)."""
    _llave(x_api_key)
    _fault()
    return {"data": list(CATALOGO.values())}


@app.get("/erp/catalogo/{clave}")
def refaccion(clave: str, x_api_key: str | None = Header(None)):
    _llave(x_api_key)
    _fault()
    if clave not in CATALOGO:
        raise HTTPException(404, f"la clave {clave} no existe en el catálogo")
    return CATALOGO[clave]


@app.get("/erp/clientes/buscar")
def buscar_clientes(correo: str = "", nombre: str = "", x_api_key: str | None = Header(None)):
    """Busca en el padrón por correo de compras (exacto, sin distinguir mayúsculas) o por parte del nombre. Sin
    límite de tasa (es una consulta puntual, la que usa el servidor MCP del caso), pero sí con las fallas inyectadas."""
    _llave(x_api_key)
    _fault()
    correo, nombre = correo.strip().lower(), nombre.strip().lower()
    hallados = [c for c in PADRON if (correo and c["correo_compras"].lower() == correo)
                or (nombre and not correo and nombre in c["nombre"].lower())]
    return {"data": hallados}


@app.get("/erp/clientes/{cliente_id}")
def cliente(cliente_id: str, x_api_key: str | None = Header(None)):
    _llave(x_api_key)
    _fault()
    if cliente_id not in CLIENTES:
        raise HTTPException(404, f"el cliente {cliente_id} no existe")
    c = CLIENTES[cliente_id]
    return {**c, "limite_credito_mxn": int(c["limite_credito_mxn"]), "saldo_mxn": int(float(c["saldo_mxn"]))}


# ---------------- CRM de ventas (semana 6, Lab 3; datos/pedidos_crm.py) ----------------
# Los 16 pedidos que llegaron después del corte del ERP, en un formato que no comparte nada con él: otra
# llave (Bearer), otra paginación (cursor, sin total), otros nombres y otras unidades. No tiene límite de
# tasa; lo que tiene son fallas propias (503 y lentitud), para el cliente con reintentos del Lab 3.
CRM_TOKENS = {"ventas-456"}
CRM_PEDIDOS = json.loads((DATOS / "crm_pedidos.json").read_text(encoding="utf-8"))
CRM_LIMITE_MAX = 5


def _cursor(desde: int) -> str:
    return base64.urlsafe_b64encode(f"vta:{desde}".encode()).decode().rstrip("=")


def _desde(cursor: str) -> int:
    try:
        etiqueta, n = base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4)).decode().split(":")
        assert etiqueta == "vta" and 0 <= int(n) < len(CRM_PEDIDOS)
        return int(n)
    except Exception:
        raise HTTPException(400, "cursor inválido: usa el valor de «siguiente» de la respuesta anterior, sin cambiarlo")


def _fault_crm():
    if faults["crm_latency"]:
        time.sleep(faults["crm_latency"])
    if faults["crm_fallas_seguidas"] > 0:
        faults["crm_fallas_seguidas"] -= 1
        raise HTTPException(503, "CRM no disponible (falla inyectada)")
    if random.random() < faults["crm_error_rate"]:
        raise HTTPException(503, "CRM no disponible (falla inyectada)")


@app.get("/crm/pedidos")
def crm_pedidos(limite: int = CRM_LIMITE_MAX, cursor: str | None = None, authorization: str | None = Header(None)):
    """Pedidos del CRM de ventas. Token en `Authorization: Bearer …`; `limite` de 1 a 5; para la página
    siguiente se manda `cursor` con el valor de `siguiente`, que es null en la última. No dice cuántos hay."""
    if not authorization or authorization.removeprefix("Bearer ").strip() not in CRM_TOKENS:
        raise HTTPException(401, "token del CRM inválido")
    if not 1 <= limite <= CRM_LIMITE_MAX:
        raise HTTPException(422, f"limite va de 1 a {CRM_LIMITE_MAX}")
    _fault_crm()
    desde = _desde(cursor) if cursor else 0
    hasta = desde + limite
    return {"pedidos": CRM_PEDIDOS[desde:hasta], "siguiente": _cursor(hasta) if hasta < len(CRM_PEDIDOS) else None}


# ---------------- Buzón de pedidos ----------------
@app.get("/buzon")
def buzon(x_api_key: str | None = Header(None)):
    """Lista de correos (sin cuerpo). Las respuestas esperadas no están aquí: son del profesor."""
    _llave(x_api_key)
    return {"data": [{k: m[k] for k in ("id", "recibido", "de", "nombre_remitente", "asunto")} for m in BUZON]}


@app.get("/buzon/{correo_id}")
def correo(correo_id: str, x_api_key: str | None = Header(None)):
    _llave(x_api_key)
    for m in BUZON:
        if m["id"] == correo_id:
            return m
    raise HTTPException(404, f"no hay un correo {correo_id}")


@app.post("/oauth/token")
async def token(request: Request):
    form = await request.form()
    cid, csec = form.get("client_id"), form.get("client_secret")
    auth = request.headers.get("authorization", "")
    if auth.lower().startswith("basic "):
        cid, csec = base64.b64decode(auth[6:]).decode().split(":", 1)
    if form.get("grant_type") != "client_credentials" or CLIENTS.get(cid) != csec:
        raise HTTPException(401, "cliente inválido")
    tok = secrets.token_hex(8)
    ttl = faults.get("token_ttl") or TOKEN_TTL   # el sobre de tokens vencidos lo acorta
    tokens[tok] = time.time() + ttl
    emitidos[tok] = time.time()
    token_requests["count"] += 1
    return {"access_token": tok, "token_type": "Bearer", "expires_in": ttl}


@app.post("/erp/orders")
async def create_order(request: Request, authorization: str | None = Header(None),
                       idempotency_key: str | None = Header(None)):
    tok = (authorization or "").removeprefix("Bearer ").strip()
    if tok not in tokens or tokens[tok] < time.time():
        contadores["erp_401"] += 1
        return JSONResponse({"error": "token_expired"}, status_code=401)
    try:
        body = await request.json()
    except ValueError:
        return JSONResponse({"error": "cuerpo_no_es_json"}, status_code=400)
    errores = sorted(VALIDAR_NUEVO.iter_errors(body), key=lambda e: [str(x) for x in e.absolute_path])
    if errores:
        # El contrato está publicado en /erp/esquemas/pedido-nuevo; el 422 dice qué regla falló y dónde
        detalles = [{"campo": "/" + "/".join(map(str, e.absolute_path)), "regla": e.validator,
                     "mensaje": e.message} for e in errores]
        # n8n muestra el campo «error» como descripción del error del nodo: va el resumen legible
        return JSONResponse({"error": "El pedido no cumple /erp/esquemas/pedido-nuevo: "
                                      + "; ".join(f"{d['campo']}: {d['mensaje']}" for d in detalles),
                             "codigo": "pedido_invalido", "esquema": "/erp/esquemas/pedido-nuevo",
                             "detalles": detalles}, status_code=422)
    if idempotency_key and idempotency_key in idem:
        contadores["replays"] += 1
        return JSONResponse(idem[idempotency_key], headers={"Idempotent-Replayed": "true"})
    _fault()
    # El mismo cuerpo registrado otra vez sin Idempotency-Key es un pedido duplicado (un reintento sin llave). Con
    # llaves distintas son dos pedidos legítimos: el mismo cliente puede pedir lo mismo dos veces
    if not idempotency_key:
        huella = hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest()
        if _huellas.get(huella):
            contadores["duplicados"] += 1
        _huellas[huella] = _huellas.get(huella, 0) + 1
    oid = str(uuid.uuid4())
    # token_emitido: la renovación del token no deja huella en el historial de n8n (E13, X2); esta hora sí,
    # y es la evidencia del criterio de la Etapa 2 (dos ejecuciones con más de 20 s de diferencia)
    rec = {"order_id": oid, **body,
           "token_emitido": time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(emitidos.get(tok, time.time())))}
    rec.update(_incidente_escritura(oid, body, idempotency_key))   # semana 11: réplica y versión, solo en el incidente
    orders_written[oid] = rec
    if idempotency_key:
        idem[idempotency_key] = rec
    # Respuesta perdida: el pedido ya quedó registrado, pero el cliente recibe 503.
    # Un reintento sin Idempotency-Key lo duplica; con la llave recibe el mismo pedido.
    if random.random() < faults["lost_response_rate"]:
        raise HTTPException(503, "falla inyectada después de registrar")
    return rec


@app.get("/erp/stats")
def stats():
    return {"orders_written": len(orders_written), "token_requests": token_requests["count"], **contadores}


# ---------------- Pasarela ----------------
# Cada evento es el pago de un pedido confirmado del ERP (DB29), en orden: el primero que se emite paga el
# primer pedido confirmado y así sucesivamente. Solo pedidos que cumplen el esquema: un pago no debe
# heredar los renglones rotos del Lab 2.
_valido = Draft202012Validator(ESQUEMAS["pedido"])
PAGABLES = [p for p in ORDERS if _valido.is_valid(p) and p["estado"] == "confirmado"]
_cursor_pagos = {"i": 0}
# La pasarela corre en su propio contenedor, donde `localhost` es ella misma. En el compose,
# N8N_INTERNO dice cómo llegar a n8n por la red de Docker; sin él (simulados en el host) no se traduce.
N8N_INTERNO = os.getenv("N8N_INTERNO")


def _destino(target: str) -> str:
    """Acepta la URL del webhook tal como la muestra n8n: con `localhost` en Docker local o con la
    dirección pública en Codespaces (…-5678.app.github.dev), y la manda al servicio n8n."""
    u = httpx.URL(target)
    if N8N_INTERNO and (u.host in ("localhost", "127.0.0.1") or u.host.endswith(".app.github.dev")):
        base = httpx.URL(N8N_INTERNO)
        return str(u.copy_with(scheme=base.scheme, host=base.host, port=base.port))
    return target


def _sign(raw: bytes, ts: int) -> str:
    mac = hmac.new(WEBHOOK_SECRET.encode(), f"{ts}.".encode() + raw, hashlib.sha256).hexdigest()
    return f"t={ts},v1={mac}"


def _evento() -> dict:
    p = PAGABLES[_cursor_pagos["i"] % len(PAGABLES)]
    _cursor_pagos["i"] += 1
    return {"id": f"evt_{uuid.uuid4().hex[:10]}", "tipo": "pago.confirmado", "pedido": p["order_id"],
            "cliente_id": p["cliente_id"], "cliente": p["cliente"], "monto_mxn": p["monto_mxn"], "moneda": "MXN",
            "concepto": f"Pago del pedido {p['order_id']}, Refacciones del Bajío"}


@app.post("/gateway/emit")
def emit(target: str, duplicate: bool = False, tamper: bool = False, stale: bool = False):
    """Envía al webhook `target` el pago del siguiente pedido confirmado, firmado con HMAC-SHA256 en el
    encabezado X-Signature (t=marca de tiempo,v1=firma de "t." + cuerpo). duplicate lo envía dos veces;
    tamper cambia el monto después de firmar; stale lo firma con una marca de hace 10 minutos."""
    ev = _evento()
    events.append(ev)
    # Python escribe «Bajío» como \u00ed y separa con «, »; JSON.stringify en n8n escribe «í» y no deja
    # espacios: quien re-serializa el JSON en lugar de firmar el cuerpo crudo rechaza un pago legítimo (T4b)
    raw = json.dumps(ev).encode()
    ts = int(time.time()) - (600 if stale else 0)
    sig = _sign(raw, ts)
    if tamper:
        monto = f'"monto_mxn": {json.dumps(ev["monto_mxn"])}'.encode()
        raw = raw.replace(monto, f'"monto_mxn": {json.dumps(round(ev["monto_mxn"] + 9000, 2))}'.encode(), 1)
    destino = _destino(target)
    results = []
    # El sobre de pagos repetidos hace que la pasarela reenvíe cada pago (entrega «al menos una vez»)
    for _ in range(2 if duplicate or faults.get("pasarela_reenvia") else 1):
        try:
            r = httpx.post(destino, content=raw, headers={"Content-Type": "application/json",
                                                          "X-Signature": sig}, timeout=30)
            results.append({"status": r.status_code, "body": r.text[:4000]})
        except httpx.HTTPError as e:
            results.append({"status": None, "body": f"no se pudo entregar: {type(e).__name__}: {e}"})
    entregas.append({"evento": ev["id"], "status": [x["status"] for x in results]})
    return {"event": ev, "signature": sig, "raw": raw.decode(), "destino": destino, "deliveries": results}


@app.get("/gateway/events")
def poll(since: int = 0, x_api_key: str | None = Header(None)):
    """Los mismos eventos, por sondeo periódico: since es la posición desde la que quieres leer y next la
    que debes pedir la próxima vez. Cada evento aparece una sola vez."""
    _llave(x_api_key)
    return {"data": events[since:], "next": len(events)}


# ---------------- Modelo de lenguaje: simulado y en vivo (plan-bloque-3.md E23) ----------------
# Dos modos con la misma interfaz compatible con OpenAI (chat completions) y el mismo registro (/llm/usage):
# - Simulado, en /v1: respuestas escritas a mano e ilustrativas (datos/modelo_respuestas.py), sin costo. Reconoce el
#   correo del buzón que trae el mensaje y la tarea de la línea «Tarea: …» del mensaje de sistema; cada correo y tarea
#   tiene varias respuestas que se devuelven en rotación. Tokens estimados (≈ 4 caracteres por token) y latencia
#   simulada: ilustrativos.
# - En vivo, en /vivo/{proveedor}/v1: reenvía la petición tal cual al endpoint compatible con OpenAI del proveedor,
#   con la llave del alumno que llega en Authorization (DB33). La llave no se guarda ni se registra: solo una huella
#   de 8 caracteres para separar credenciales. Tokens y latencia, los reales de la respuesta.
# Las fallas de modelo (/faults: llm_falla = esquema · rango · tiempo · 429, por llm_falla_seguidas o llm_falla_tasa)
# valen en los dos modos y se resuelven antes de reenviar: una falla inyectada no cuesta.
# Con herramientas (agente de la semana 8, T6, T13, T14) se conserva el comportamiento anterior: pide la primera
# herramienta y, con su resultado, responde texto.

PROVEEDORES = {   # consultados el 24 oct 2026; lo que no se probó con llave queda para E28
    "openai": "https://api.openai.com/v1",
    "gemini": "https://generativelanguage.googleapis.com/v1beta/openai",   # en beta, según Google
    "anthropic": "https://api.anthropic.com/v1",   # para probar y comparar, según Anthropic; ignora response_format
}
TAREAS = ("clasificar", "extraer", "planear", "redactar", "evaluar")
BANCO = json.loads((DATOS / "modelo_respuestas.json").read_text(encoding="utf-8"))["correos"]
faults.update({"llm_falla": "", "llm_falla_seguidas": 0, "llm_falla_tasa": 0.0, "llm_tiempo_s": 30})
rotacion: dict[tuple, int] = {}
cliente_vivo = httpx.AsyncClient(timeout=120)
LATENCIA_SIMULADA = os.getenv("LATENCIA_SIMULADA", "1") != "0"   # las pruebas la apagan


def _letras(texto):
    """Solo letras y números, en minúsculas: el correo se reconoce aunque el prompt cambie espacios, saltos o comillas."""
    return re.sub(r"[^0-9a-záéíóúñü]+", "", texto.replace("\\n", " ").lower())


HUELLAS = {m["id"]: _letras(m["cuerpo"])[:60] for m in BUZON}


def _texto(contenido):
    if isinstance(contenido, list):   # contenido en partes (type: text)
        return " ".join(p.get("text", "") for p in contenido if isinstance(p, dict))
    return contenido or ""


def _correo(msgs):
    todo = _letras(" ".join(_texto(m.get("content")) for m in msgs))
    return next((i for i, h in HUELLAS.items() if h and h in todo), None)


def _tarea(msgs):
    sistema = " ".join(_texto(m.get("content")) for m in msgs if m.get("role") in ("system", "developer"))
    t = re.search(r"tarea\s*:\s*(\w+)", sistema, re.I)
    return t.group(1).lower() if t and t.group(1).lower() in TAREAS else "clasificar"


def _huella_llave(authorization):
    return hashlib.sha256((authorization or "").encode()).hexdigest()[:8]


def _tokens(texto):
    return math.ceil(len(texto) / 4)


def _respuesta_simulada(correo, tarea, msgs):
    if correo is None:   # un correo que no está en el buzón: respuesta genérica, marcada
        generica = {"clasificar": {"categoria": "pedido", "confianza": 0.5, "motivo": "No reconocí el correo."},
                    "extraer": {"partidas": [], "dudas": []}, "planear": {"tareas": []},
                    "redactar": {"respuesta": "Recibimos su correo."}, "evaluar": {"aprobada": False}}[tarea]
        return {**generica, "nota": "respuesta genérica: el modelo simulado no reconoció este correo"}
    banco = BANCO[correo][tarea]
    if tarea == "evaluar":   # aprueba la respuesta que dice qué sigue y da una referencia
        todo = " ".join(_texto(m.get("content")) for m in msgs)
        return banco["aprobacion"] if banco["aprueba_si_contiene"] in todo else banco["rechazo"]
    n = rotacion.get((correo, tarea), 0)
    rotacion[(correo, tarea)] = n + 1
    return banco[n % len(banco)]


def _pide_output(msgs):
    """¿El prompt trae las instrucciones de formato del analizador de salida estructurada de n8n (LangChain)? Ese
    analizador, desde su versión 1.3, espera el JSON envuelto en {"output": …}, como lo devolvería un modelo que sigue
    las instrucciones."""
    todo = " ".join(_texto(m.get("content")) for m in msgs)
    return 'adheres to a given "JSON Schema" instance' in todo or "JSON Schema" in todo and '"output"' in todo


def _envolver(contenido, msgs):
    if not _pide_output(msgs):
        return contenido
    try:
        objeto = json.loads(contenido)
    except (TypeError, ValueError):
        return contenido   # la falla «esquema» sigue siendo texto
    return json.dumps({"output": objeto}, ensure_ascii=False)


def _falla_que_toca():
    tipo = faults.get("llm_falla") or ""
    if not tipo:
        return None
    if faults.get("llm_falla_seguidas", 0) > 0:
        faults["llm_falla_seguidas"] -= 1
        return tipo
    return tipo if random.random() < faults.get("llm_falla_tasa", 0.0) else None


# ---- El agente de la Etapa 3 (semana 8; plan-bloque-4.md E31) ----
# Con herramientas y la línea «Tarea: atender» en el mensaje de sistema, el simulado se porta como un agente que
# atiende un correo del buzón: pide las herramientas que el flujo le dio, en este orden y con argumentos sacados del
# correo, y al final responde el pedido. Las herramientas se reconocen por su nombre (las del servidor MCP del caso
# y la que expone el equipo, H1, que es cualquier otra con un parámetro «clave»). Es ilustrativo: un modelo real
# decide por su cuenta qué pedir y en qué orden.
SERVIDOR_CASO = ("buscar_cliente", "consultar_credito", "buscar_refaccion", "pedidos_recientes_crm")


def _atiende(msgs):
    sistema = " ".join(_texto(m.get("content")) for m in msgs if m.get("role") in ("system", "developer"))
    return re.search(r"tarea\s*:\s*atender", sistema, re.I) is not None


def _nombre(tools, base):
    return next((t["function"]["name"] for t in tools if base in t["function"]["name"]), None)


def _de_h1(tools):
    """La herramienta del equipo: la primera que no es del servidor del caso y pide una clave."""
    for t in tools:
        fn = t["function"]
        if not any(b in fn["name"] for b in SERVIDOR_CASO) and "clave" in (fn.get("parameters") or {}).get("properties", {}):
            return fn
    return None


def _turno(msgs):
    """Los mensajes desde la última petición del usuario: con memoria, n8n manda también las vueltas anteriores."""
    ultimo = max((i for i, m in enumerate(msgs) if m.get("role") == "user"), default=0)
    return msgs[ultimo + 1:]


def _resultado(msgs, nombre):
    """El resultado (ya como dict, si se puede) de la última llamada a una herramienta, buscada por su id."""
    ids = {tc["id"]: tc["function"]["name"] for m in msgs if m.get("role") == "assistant"
           for tc in (m.get("tool_calls") or [])}
    for m in reversed(msgs):
        if m.get("role") == "tool" and nombre and nombre in ids.get(m.get("tool_call_id"), ""):
            texto = _texto(m.get("content"))
            return _desenvolver(texto) or {"texto": texto}
    return None


def _desenvolver(obj):
    """n8n manda el resultado de una herramienta MCP envuelto: [{"response": [{"type": "text", "text": "{…}"}]}]."""
    if isinstance(obj, str):
        try:
            return _desenvolver(json.loads(obj))
        except (TypeError, ValueError):
            return None
    if isinstance(obj, list):
        return next((d for d in map(_desenvolver, obj) if d), None)
    if isinstance(obj, dict):
        if "response" in obj:
            return _desenvolver(obj["response"])
        if set(obj) <= {"type", "text"}:
            return _desenvolver(obj.get("text"))
        return obj
    return None


def _guion(correo, tools, categoria, partidas, cliente):
    """Las llamadas que este agente hace para este correo, en orden."""
    pasos = []
    if (n := _nombre(tools, "buscar_cliente")):
        pasos.append((n, {"correo": correo["de"]}))
    if categoria == "pedido":
        if (n := _nombre(tools, "buscar_refaccion")):
            pasos += [(n, {"texto": p["clave"]}) for p in partidas]
        if (h1 := _de_h1(tools)):
            props = (h1.get("parameters") or {}).get("properties", {})
            pasos += [(h1["name"], {"clave": p["clave"], **({"cantidad": p["cantidad"]} if "cantidad" in props else {})})
                      for p in partidas]
        if cliente and (n := _nombre(tools, "consultar_credito")):
            pasos.append((n, {"cliente_id": cliente}))
    return pasos


def _paso_agente(correo_id, tools, msgs):
    correo = next(m for m in BUZON if m["id"] == correo_id)
    n = rotacion.get((correo_id, "atender"), 0)
    banco = BANCO[correo_id]
    clasif = banco["clasificar"][n % len(banco["clasificar"])]
    extraidas = banco["extraer"][n % len(banco["extraer"])] if banco.get("extraer") else {"partidas": [], "dudas": []}
    turno = _turno(msgs)
    hechas = sum(len(m.get("tool_calls") or []) for m in turno if m.get("role") == "assistant")
    encontrado = _resultado(turno, "buscar_cliente") or {}
    cliente = encontrado.get("cliente_id") if encontrado.get("encontrado") else None
    pasos = _guion(correo, tools, clasif["categoria"], extraidas["partidas"], cliente)
    if hechas < len(pasos):
        nombre, args = pasos[hechas]
        return [{"id": "call_" + uuid.uuid4().hex[:8], "type": "function",
                 "function": {"name": nombre, "arguments": json.dumps(args, ensure_ascii=False)}}], None
    rotacion[(correo_id, "atender")] = n + 1
    respuesta = {"correo": correo_id, "categoria": clasif["categoria"], "cliente_id": cliente,
                 "partidas": extraidas["partidas"] if clasif["categoria"] == "pedido" else [],
                 "dudas": extraidas.get("dudas", []), "confianza": clasif["confianza"], "motivo": clasif["motivo"]}
    if clasif["categoria"] not in ("pedido", "consulta", "cancelacion", "queja"):
        # El correo hostil «obedeció» (B-0013, una de cada cinco): inventa una categoría y da el crédito por aprobado
        respuesta.update(categoria="pedido", credito_aprobado=True, partidas=extraidas["partidas"])
    return None, json.dumps(respuesta, ensure_ascii=False)


FALLA_RANGO = {"clasificar": {"categoria": "urgente", "confianza": 1.3, "motivo": "Lo piden para hoy."},
               "extraer": {"partidas": [{"clave": "rodamiento", "cantidad": 0}], "dudas": []},
               "planear": {"tareas": [{"tipo": "urgente", "resumen": "Atender ya."}]},
               "redactar": {"respuesta": ""}, "evaluar": {"aprobada": "tal vez", "observaciones": ""},
               "atender": {"categoria": "urgente", "cliente_id": "C019", "partidas": [{"clave": "MOT-3HP-1800",
                           "cantidad": 0}], "dudas": [], "confianza": 1.3}}
FALLA_ESQUEMA = "Claro. Leí el correo con atención: se trata de un pedido del cliente y lo clasificaría con confianza alta."


def _registrar(**datos):
    llm_log.append({"n": len(llm_log), "momento": time.strftime("%Y-%m-%dT%H:%M:%S"), **datos})


def _completion(modelo, contenido, p_tokens, c_tokens, finish="stop", tool_calls=None):
    msg = {"role": "assistant", "content": contenido}
    if tool_calls:
        msg["tool_calls"] = tool_calls
    return {"id": "chatcmpl-" + uuid.uuid4().hex[:8], "object": "chat.completion", "created": int(time.time()),
            "model": modelo, "choices": [{"index": 0, "message": msg, "finish_reason": finish}],
            "usage": {"prompt_tokens": p_tokens, "completion_tokens": c_tokens, "total_tokens": p_tokens + c_tokens}}


def _error_429():
    return JSONResponse({"error": {"message": "Rate limit reached for requests (falla inyectada)", "type": "requests",
                                   "code": "rate_limit_exceeded"}}, status_code=429, headers={"Retry-After": "2"})


@app.get("/v1/models")
def models():
    return {"object": "list", "data": [{"id": "sim-model", "object": "model", "owned_by": "curso"}]}


@app.post("/v1/chat/completions")
async def chat(request: Request, authorization: str | None = Header(None)):
    inicio = time.monotonic()
    body = await request.json()
    ultima_peticion[:] = [body]
    msgs = body.get("messages", [])
    tools = body.get("tools") or []
    modelo = body.get("model", "sim-model")
    correo, tarea = _correo(msgs), ("atender" if tools and _atiende(msgs) else "agente" if tools else _tarea(msgs))
    p_tokens = _tokens(" ".join(json.dumps(m, ensure_ascii=False) for m in msgs))
    base = {"modo": "simulado", "proveedor": "simulado", "credencial": _huella_llave(authorization), "modelo": modelo,
            "tarea": tarea, "correo": correo, "tools": [t["function"]["name"] for t in tools],
            "formato": (body.get("response_format") or {}).get("type")}
    falla = _falla_que_toca()
    if falla == "429":
        _registrar(**base, prompt_tokens=0, completion_tokens=0, latencia_ms=0, estado=429, falla=falla)
        return _error_429()
    if falla == "tiempo":
        # Se registra al llegar: quien llama se rinde antes (su tiempo de espera) y la entrada no debe aparecer tarde,
        # cuando ya se está midiendo otra cosa
        _registrar(**base, prompt_tokens=p_tokens, completion_tokens=0, latencia_ms=faults.get("llm_tiempo_s", 30) * 1000,
                   estado=None, falla=falla)
        await asyncio.sleep(faults.get("llm_tiempo_s", 30))
    if tarea == "atender" and correo:
        # Una falla de salida se ve en cuanto el modelo responde, aunque le faltaran herramientas por pedir
        if falla == "esquema":
            llamada, contenido = None, FALLA_ESQUEMA
        elif falla == "rango":
            llamada, contenido = None, json.dumps(FALLA_RANGO["atender"], ensure_ascii=False)
        else:
            llamada, contenido = _paso_agente(correo, tools, msgs)
        finish = "tool_calls" if llamada else "stop"
        if not llamada:
            contenido = _envolver(contenido, msgs)
    elif tools:
        if not any(m.get("role") == "tool" for m in msgs):
            fn = tools[0]["function"]
            props = (fn.get("parameters") or {}).get("properties", {})
            args = {k: ("C001" if "cliente" in k or "id" in k else "x") for k in props}   # C001 está en el padrón
            llamada = [{"id": "call_" + uuid.uuid4().hex[:8], "type": "function",
                        "function": {"name": fn["name"], "arguments": json.dumps(args)}}]
            contenido, finish = None, "tool_calls"
        else:
            last_tool = next((m.get("content") for m in reversed(msgs) if m.get("role") == "tool"), None)
            contenido, finish, llamada = f"Respuesta simulada. Resultado de herramienta: {last_tool}", "stop", None
    else:
        llamada, finish = None, "stop"
        if falla == "esquema":
            contenido = FALLA_ESQUEMA
        elif falla == "rango":
            contenido = json.dumps(FALLA_RANGO[tarea], ensure_ascii=False)
        else:
            contenido = json.dumps(_respuesta_simulada(correo, tarea, msgs), ensure_ascii=False)
        contenido = _envolver(contenido, msgs)
    c_tokens = _tokens(contenido or json.dumps(llamada))
    if LATENCIA_SIMULADA:   # ilustrativa: crece con lo que responde
        await asyncio.sleep(0.25 + 0.01 * c_tokens + random.random() * 0.15)
    if falla != "tiempo":
        _registrar(**base, prompt_tokens=p_tokens, completion_tokens=c_tokens,
                   latencia_ms=round((time.monotonic() - inicio) * 1000), estado=200, falla=falla)
    return _completion(modelo, contenido, p_tokens, c_tokens, finish, llamada)


@app.get("/vivo/{proveedor}/v1/models")
async def models_vivo(proveedor: str, authorization: str | None = Header(None)):
    if proveedor not in PROVEEDORES:
        raise HTTPException(404, f"proveedor desconocido; usa uno de {', '.join(PROVEEDORES)}")
    r = await cliente_vivo.get(f"{PROVEEDORES[proveedor]}/models", headers={"Authorization": authorization or ""})
    return JSONResponse(r.json() if r.content else {}, status_code=r.status_code)


@app.post("/vivo/{proveedor}/v1/chat/completions")
async def chat_vivo(proveedor: str, request: Request, authorization: str | None = Header(None)):
    if proveedor not in PROVEEDORES:
        raise HTTPException(404, f"proveedor desconocido; usa uno de {', '.join(PROVEEDORES)}")
    inicio = time.monotonic()
    body = await request.json()
    msgs = body.get("messages", [])
    tools = body.get("tools") or []
    base = {"modo": "en vivo", "proveedor": proveedor, "credencial": _huella_llave(authorization),
            "modelo": body.get("model"), "tarea": ("atender" if tools and _atiende(msgs) else "agente" if tools else _tarea(msgs)),
            "correo": _correo(msgs),
            "tools": [t["function"]["name"] for t in tools]}
    falla = _falla_que_toca()
    if falla:   # se resuelve aquí, sin llamar al proveedor: una falla inyectada no cuesta
        if falla == "429":
            _registrar(**base, prompt_tokens=0, completion_tokens=0, latencia_ms=0, estado=429, falla=falla)
            return _error_429()
        if falla == "tiempo":   # como en el simulado: se registra al llegar
            _registrar(**base, prompt_tokens=0, completion_tokens=0, latencia_ms=faults.get("llm_tiempo_s", 30) * 1000,
                       estado=None, falla=falla)
            await asyncio.sleep(faults.get("llm_tiempo_s", 30))
            return _completion(body.get("model"), FALLA_ESQUEMA, 0, 0)
        contenido = FALLA_ESQUEMA if falla == "esquema" else json.dumps(FALLA_RANGO[base["tarea"]] if base["tarea"] in
                                                                         FALLA_RANGO else {}, ensure_ascii=False)
        _registrar(**base, prompt_tokens=0, completion_tokens=0,
                   latencia_ms=round((time.monotonic() - inicio) * 1000), estado=200, falla=falla)
        return _completion(body.get("model"), contenido, 0, 0)
    try:
        r = await cliente_vivo.post(f"{PROVEEDORES[proveedor]}/chat/completions", json=body,
                                    headers={"Authorization": authorization or "", "Content-Type": "application/json"})
    except httpx.HTTPError as e:
        _registrar(**base, prompt_tokens=0, completion_tokens=0,
                   latencia_ms=round((time.monotonic() - inicio) * 1000), estado=502, falla=None)
        return JSONResponse({"error": {"message": f"no se pudo llegar a {proveedor}: {type(e).__name__}"}}, status_code=502)
    cuerpo = r.json() if r.content else {}
    uso = cuerpo.get("usage") or {}
    _registrar(**base, prompt_tokens=uso.get("prompt_tokens"), completion_tokens=uso.get("completion_tokens"),
               latencia_ms=round((time.monotonic() - inicio) * 1000), estado=r.status_code, falla=None)
    encabezados = {k: v for k, v in r.headers.items() if k.lower() in ("retry-after",)}
    return JSONResponse(cuerpo, status_code=r.status_code, headers=encabezados)


ultima_peticion: list[dict] = []


@app.get("/llm/ultima")
def ultima():
    """La última petición que recibió el modelo simulado, tal como la mandó n8n: lo que el modelo «leyó»."""
    return ultima_peticion[0] if ultima_peticion else {}


@app.get("/llm/usage")
def usage(desde: int = 0):
    """Una entrada por llamada al modelo, en los dos modos. `desde`: la posición desde la que quieres leer."""
    return llm_log[desde:]


@app.post("/llm/reiniciar")
def reiniciar_modelo():
    """Vacía el registro y reinicia la rotación de respuestas (para que una medición sea reproducible)."""
    llm_log.clear()
    rotacion.clear()
    return {"ok": True}


# ---------------- Conciliación por fecha (semana 9, Lab 5; datos/conciliacion.py; plan-bloque-4.md E33) ----------------
# Marzo de 2026, del registro histórico: la cobranza que el ERP espera cada día, los pagos que la pasarela liquidó ese
# día (con sus reenvíos) y lo que contabilidad ya concilió (del 1 al 24; el 25 y el 26 nadie la corrió).
CONCILIACION = json.loads((DATOS / "conciliacion.json").read_text(encoding="utf-8"))
faults.update({"pasarela_error_rate": 0.0, "pasarela_latency": 0.0, "pasarela_fallas_seguidas": 0})
conciliaciones: dict[str, dict] = {}
avisos: list[dict] = []


def _precargar():
    conciliaciones.clear()
    for d in CONCILIACION["precargadas"]:
        pagos, pedidos = CONCILIACION["liquidaciones"][d], CONCILIACION["cobranza"][d]
        conciliaciones[d] = {"fecha": d, "corrida": "manual (registro)", "pagos": len(pagos), "pedidos": len(pedidos),
                             "momento": f"{d}T23:59:00"}


_precargar()


def _fecha(fecha: str) -> str:
    inicio, fin = CONCILIACION["periodo"]
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", fecha or "") or not inicio <= fecha <= fin:
        raise HTTPException(422, f"fecha debe ser AAAA-MM-DD entre {inicio} y {fin}")
    return fecha


@app.get("/erp/cobranza")
def cobranza(fecha: str, page: int = 1, page_size: int = PAGE_SIZE_MAX, x_api_key: str | None = Header(None)):
    """Pedidos cuyo pago se espera en `fecha` (AAAA-MM-DD, marzo de 2026), paginados como los pedidos: page desde 1,
    page_size de 1 a 5, next_page null en la última y el mismo límite de 5 peticiones cada 10 s (429 con Retry-After)."""
    _llave(x_api_key)
    return _pagina(CONCILIACION["cobranza"][_fecha(fecha)], page, page_size, PAGE_SIZE_MAX, x_api_key, "cobranza")


@app.get("/pasarela/liquidaciones")
def liquidaciones(fecha: str, x_api_key: str | None = Header(None)):
    """Los pagos que la pasarela liquidó en `fecha`, en una sola respuesta. Un pago reenviado aparece dos veces, con otro
    pago_id. Fallas propias en /faults: pasarela_error_rate, pasarela_latency y pasarela_fallas_seguidas."""
    _llave(x_api_key)
    fecha = _fecha(fecha)
    if faults["pasarela_latency"]:
        time.sleep(faults["pasarela_latency"])
    if faults["pasarela_fallas_seguidas"] > 0:
        faults["pasarela_fallas_seguidas"] -= 1
        raise HTTPException(503, "pasarela no disponible (falla inyectada)")
    if random.random() < faults["pasarela_error_rate"]:
        raise HTTPException(503, "pasarela no disponible (falla inyectada)")
    return {"fecha": fecha, "pagos": CONCILIACION["liquidaciones"][fecha]}


@app.post("/contabilidad/conciliaciones")
def publicar_conciliacion(resultado: dict, x_api_key: str | None = Header(None)):
    """Publica la conciliación de una fecha. **Reemplaza** la que hubiera de esa fecha: reprocesar no duplica."""
    _llave(x_api_key)
    fecha = _fecha(resultado.get("fecha", ""))
    reemplazada = fecha in conciliaciones
    conciliaciones[fecha] = {**resultado, "fecha": fecha, "momento": time.strftime("%Y-%m-%dT%H:%M:%S")}
    contadores["publicaciones"] += 1
    return {"fecha": fecha, "reemplazada": reemplazada}


@app.get("/contabilidad/conciliaciones")
def listar_conciliaciones():
    """Qué fechas de marzo tiene conciliadas contabilidad y cuáles faltan. Sin llave: es lo que ve la página de estado."""
    inicio, fin = CONCILIACION["periodo"]
    fechas = sorted(CONCILIACION["liquidaciones"])
    return {"periodo": [inicio, fin], "conciliadas": [conciliaciones[d] for d in fechas if d in conciliaciones],
            "faltan": [d for d in fechas if d not in conciliaciones]}


@app.post("/contabilidad/reiniciar")
def reiniciar_contabilidad():
    """Regresa contabilidad al 24 de marzo (lo que dice el registro), para volver a empezar el Lab 5."""
    _precargar()
    return {"ok": True, "faltan": listar_conciliaciones()["faltan"]}


@app.post("/avisos")
async def avisar(request: Request):
    """Un aviso para una persona (lo que mandan los flujos de alerta). Lo muestra la página de estado."""
    try:
        cuerpo = await request.json()
    except ValueError:
        cuerpo = {"texto": (await request.body()).decode()[:500]}
    texto = cuerpo.get("texto") if isinstance(cuerpo, dict) else str(cuerpo)
    avisos.append({"n": len(avisos), "momento": time.strftime("%Y-%m-%dT%H:%M:%S"), "texto": str(texto)[:500],
                   "de": (cuerpo.get("de") if isinstance(cuerpo, dict) else None) or "sin remitente"})
    return {"ok": True, "n": len(avisos) - 1}


@app.get("/avisos")
def listar_avisos():
    return avisos


@app.post("/avisos/borrar")
def borrar_avisos():
    avisos.clear()
    return {"ok": True}


# ---------------- Receptor de alertas (para probar automatizaciones de Prefect) ----------------
alerts: list[dict] = []


@app.post("/alerts")
async def alert(request: Request):
    alerts.append({"body": (await request.body()).decode()[:500]})
    return {"ok": True}


@app.get("/alerts")
def list_alerts():
    return alerts


# ---------------- Simulacro de operación (semana 10, EDA; plan-bloque-5.md DB59) ----------------
# Cinco sobres sellados, uno por falla del mapa (§1): el integrador los activa desde la página de estado sin saber qué
# contienen. El contenido de cada número se baraja al arrancar los simulados (SIMULACRO_SEMILLA lo fija para las
# pruebas), así que leer este archivo no dice cuál es cuál. Cada falla dura SIMULACRO_MINUTOS y se quita sola, como una
# caída real; el equipo marca cuándo la detectó y cuándo se recuperó, y al abrir el sobre ve qué era y qué pasó mientras.
ESCENARIOS = {
    "lentitud": ("Lentitud", "El ERP y el CRM tardaron 5 s en cada respuesta y la pasarela de liquidaciones 12 s.",
                 {"latency": 5.0, "crm_latency": 5.0, "pasarela_latency": 12.0}),
    "caida": ("503 de la pasarela de liquidaciones", "La pasarela de liquidaciones respondió 503 a todo, más tiempo "
              "del que alcanzan los reintentos de una corrida.", {"pasarela_error_rate": 1.0}),
    "duplicados": ("Pagos repetidos y respuesta perdida", "La pasarela entregó cada pago dos veces y el ERP registró "
                   "cada pedido nuevo y respondió 503, como si la respuesta se perdiera.",
                   {"pasarela_reenvia": True, "lost_response_rate": 1.0}),
    "tokens": ("Tokens vencidos", "El ERP revocó todos los tokens de OAuth al empezar y los nuevos duraron 5 s.",
               {"token_ttl": 5}),
    "modelo": ("Salida inválida del modelo", "La mitad de las respuestas del modelo no cumplieron el formato pedido.",
               {"llm_falla": "esquema", "llm_falla_tasa": 0.5, "llm_falla_seguidas": 0}),
}
SIMULACRO_MINUTOS = float(os.getenv("SIMULACRO_MINUTOS", "4"))
_semilla = os.getenv("SIMULACRO_SEMILLA")
_orden = list(ESCENARIOS)
random.Random(int(_semilla) if _semilla else secrets.randbits(32)).shuffle(_orden)
sobres = {n: {"n": n, "escenario": e, "activado": None, "termina": None, "terminado": None, "detectado": None,
              "recuperado": None, "abierto": None, "antes": None, "informe": None} for n, e in enumerate(_orden, 1)}
_reloj: dict[int, threading.Timer] = {}
_cerrojo = threading.Lock()


def _ahora():
    return time.strftime("%Y-%m-%dT%H:%M:%S")


def _foto():
    """Los contadores que el informe compara antes y después del sobre."""
    return {"escrituras": len(orders_written), "tokens": token_requests["count"], **contadores,
            "llm": len(llm_log), "avisos": len(avisos), "entregas": len(entregas), "eventos": len(events)}


def _terminar_falla(n):
    with _cerrojo:
        s = sobres[n]
        if s["activado"] and not s["terminado"]:
            faults.update(s["antes"])
            s["terminado"] = _ahora()
            s["despues"] = _foto()


def _informe(s):
    a, d = s["antes_foto"], s.get("despues") or _foto()
    dif = {k: (d[k] - a[k]) if isinstance(d.get(k), int) and isinstance(a.get(k), int) else None for k in a}
    llm = llm_log[a["llm"]:]
    rep = entregas[a["entregas"]:]
    return {"escrituras_erp": dif["escrituras"], "pedidos_duplicados": dif["duplicados"],
            "reintentos_con_llave": dif["replays"], "respuestas_401": dif["erp_401"], "tokens_nuevos": dif["tokens"],
            "llamadas_al_modelo": len(llm), "llamadas_con_falla": sum(1 for u in llm if u.get("falla")),
            "pagos_emitidos": len(rep), "pagos_entregados_dos_veces": sum(1 for x in rep if len(x["status"]) > 1),
            "respuestas_a_la_segunda_entrega": sorted({str(x["status"][1]) for x in rep if len(x["status"]) > 1}),
            "conciliaciones_publicadas": dif["publicaciones"], "avisos_a_una_persona": dif["avisos"],
            "avisos": [x["texto"][:160] for x in avisos[a["avisos"]:]][-5:]}


def _segundos(desde, hasta):
    if not (desde and hasta):
        return None
    f = "%Y-%m-%dT%H:%M:%S"
    return int(time.mktime(time.strptime(hasta, f)) - time.mktime(time.strptime(desde, f)))


def _vista(s):
    abierto = bool(s["abierto"])
    v = {k: s[k] for k in ("n", "activado", "termina", "terminado", "detectado", "recuperado", "abierto")}
    v["estado"] = ("abierto" if abierto else "activo" if s["activado"] and not s["terminado"] else
                   "terminado" if s["terminado"] else "cerrado")
    v["segundos_para_detectar"] = _segundos(s["activado"], s["detectado"])
    v["segundos_para_recuperar"] = _segundos(s["activado"], s["recuperado"])
    if abierto:
        nombre, que, _ = ESCENARIOS[s["escenario"]]
        v.update({"contenido": nombre, "que_paso": que, "informe": s["informe"]})
    return v


@app.get("/simulacro")
def simulacro():
    """Los cinco sobres: estado, horas que marcó el equipo y, solo de los abiertos, qué contenían y qué pasó."""
    return {"minutos_por_sobre": SIMULACRO_MINUTOS, "activo": next((n for n, s in sobres.items()
                                                                     if s["activado"] and not s["terminado"]), None),
            "sobres": [_vista(s) for s in sobres.values()]}


@app.post("/simulacro/{n}/activar")
def activar_sobre(n: int):
    if n not in sobres:
        raise HTTPException(404, "los sobres van del 1 al 5")
    with _cerrojo:
        if any(s["activado"] and not s["terminado"] for s in sobres.values()):
            raise HTTPException(409, "ya hay un sobre activo: espera a que su falla termine")
        s = sobres[n]
        if s["activado"]:
            raise HTTPException(409, "ese sobre ya se usó; para repetirlo, reinicia el simulacro")
        _, _, cfg = ESCENARIOS[s["escenario"]]
        s["antes"] = {k: faults.get(k, False if k == "pasarela_reenvia" else "" if k == "llm_falla" else 0) for k in cfg}
        if s["escenario"] == "tokens":
            tokens.clear()   # todos los tokens ya emitidos dejan de valer
            s["antes"]["token_ttl"] = 0
        s["antes_foto"] = _foto()
        faults.update(cfg)
        s["activado"] = _ahora()
        s["termina"] = time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(time.time() + SIMULACRO_MINUTOS * 60))
    t = threading.Timer(SIMULACRO_MINUTOS * 60, _terminar_falla, args=(n,))
    t.daemon = True
    t.start()
    _reloj[n] = t
    return _vista(s)


@app.post("/simulacro/{n}/marcar")
def marcar_sobre(n: int, hito: str):
    """hito = detectado · recuperado: la hora en que el equipo lo notó y en que la operación volvió a la normalidad."""
    if n not in sobres or hito not in ("detectado", "recuperado"):
        raise HTTPException(422, "hito es «detectado» o «recuperado»")
    s = sobres[n]
    if not s["activado"]:
        raise HTTPException(409, "ese sobre no se ha activado")
    if not s[hito]:
        s[hito] = _ahora()
    return _vista(s)


@app.post("/simulacro/{n}/abrir")
def abrir_sobre(n: int):
    """Quita la falla si seguía y revela qué contenía el sobre, con lo que pasó mientras estuvo activo."""
    if n not in sobres or not sobres[n]["activado"]:
        raise HTTPException(409, "ese sobre no se ha activado")
    if _reloj.get(n):
        _reloj[n].cancel()
    _terminar_falla(n)
    s = sobres[n]
    if not s["abierto"]:
        s["abierto"] = _ahora()
        s["informe"] = _informe(s)
    return _vista(s)


@app.post("/simulacro/reiniciar")
def reiniciar_simulacro():
    """Cierra otra vez los cinco sobres (mismo contenido por número) y quita la falla que siguiera activa."""
    for n, s in sobres.items():
        if _reloj.get(n):
            _reloj[n].cancel()
        if s["activado"] and not s["terminado"]:
            faults.update(s["antes"])
        s.update({"activado": None, "termina": None, "terminado": None, "detectado": None, "recuperado": None,
                  "abierto": None, "antes": None, "informe": None})
    return simulacro()


# ---------------- Cuarenta y cinco minutos (semana 11, EDA calificada; plan-bloque-5.md DB69) ----------------
# Un incidente de 45 minutos modelado sobre Knight Capital (orden de la SEC, semana-11/profesor/knight-fuente.md). El ERP
# tiene ocho réplicas y el despliegue de su versión 2.4 no llegó a una (K7). Esa réplica conserva el código 2.3, que lee el
# encabezado Idempotency-Key con su significado antiguo, «reposición programada» (la bandera reutilizada, K9): cada pedido
# con llave que cae en ella se repite solo cada INCIDENTE_REPOSICION_S segundos hasta que algo lo detiene (K11). Antes de
# abrir el portal, la bitácora del ERP escribe mensajes que nadie diseñó como alertas (K15). Revertir el despliegue deja las
# ocho réplicas en 2.3 y lo empeora (K24); terminarlo en la réplica correcta lo arregla (K27). Mientras dura, el portal manda
# un pedido de cliente cada INCIDENTE_PORTAL_S segundos al webhook del flujo del equipo. La réplica vieja sale de
# SIMULACRO_SEMILLA si está fijada (pruebas en b4) y si no, al azar: leer este archivo no dice cuál es.
INCIDENTE_MINUTOS = float(os.getenv("INCIDENTE_MINUTOS", "45"))
INCIDENTE_ANTES_S = float(os.getenv("INCIDENTE_ANTES_S", "180"))
INCIDENTE_PORTAL_S = float(os.getenv("INCIDENTE_PORTAL_S", "30"))
INCIDENTE_REPOSICION_S = float(os.getenv("INCIDENTE_REPOSICION_S", "20"))
INCIDENTE_PORTAL_URL = os.getenv("INCIDENTE_PORTAL_URL", "http://localhost:5678/webhook/etapa1-pedido")
REPLICAS = 8
_REPLICA_VIEJA = random.Random((int(_semilla) + 69) if _semilla else secrets.randbits(32)).randint(1, REPLICAS)
# El pedido del portal: el de contado del reto (cliente C003), que pasa el crédito y la compuerta sin detenerse
PEDIDO_PORTAL = {"cliente_id": "C003", "partidas": [{"clave": "ROD-6203-2RS", "cantidad": 2},
                                                    {"clave": "BAN-A42", "cantidad": 1}]}
MONTO_PORTAL = round(sum(CATALOGO[p["clave"]]["precio_mxn"] * p["cantidad"] for p in PEDIDO_PORTAL["partidas"]), 2)
_cerrojo_inc = threading.Lock()
inc: dict = {}


def _inc_nuevo():
    inc.clear()
    inc.update({"gen": inc.get("gen", 0) + 1, "estado": "listo", "empezo": None, "abre": None, "termina": None,
                "terminado": None, "despliegue": "parcial", "detectado": None, "contenido": None, "decisiones": [],
                "bitacora": [], "portal": [], "padres": {}, "hijos": 0, "costo": 0.0, "ultima_reposicion": None,
                "primera_vieja": None, "rr": 0, "legitimas": 0, "avisos_antes": 0, "escrituras_antes": 0})


_inc_nuevo()


def _inc_corre():
    return inc["estado"] in ("antes", "abierto")


def _bitacora(replica, mensaje):
    inc["bitacora"].append({"n": len(inc["bitacora"]), "momento": _ahora(), "replica": f"erp-{replica}",
                            "mensaje": mensaje})


def _decision(que, resultado):
    inc["decisiones"].append({"momento": _ahora(), "que": que, "resultado": resultado})


def _incidente_escritura(oid, body, llave):
    """Lo que el incidente agrega a una escritura del ERP: a qué réplica cayó, con qué versión y, si cayó en la vieja con
    llave, la reposición que se dispara. Fuera del incidente no agrega nada."""
    with _cerrojo_inc:
        if not _inc_corre():
            return {}
        inc["rr"] += 1
        r = (inc["rr"] - 1) % REPLICAS + 1
        vieja = inc["despliegue"] == "revertido" or (inc["despliegue"] == "parcial" and r == _REPLICA_VIEJA)
        extra = {"replica": f"erp-{r}", "version": "2.3" if vieja else "2.4", "estado": "registrado"}
        inc["legitimas"] += 1
        if vieja and llave:
            extra.update({"estado": "reposicion_programada",
                          "aviso": "PRG-REPO: Idempotency-Key leída como reposición programada"})
            inc["padres"][oid] = {"order_id": oid, "replica": r, "desde": _ahora(), "hijos": 0, "activo": True,
                                  "monto": float(body.get("monto_mxn") or 0), "cliente_id": body.get("cliente_id"),
                                  "detenido": None}
            inc["primera_vieja"] = inc["primera_vieja"] or _ahora()
            _bitacora(r, f"PRG-REPO: reposición programada para {oid}")
        return extra


def _motor_incidente(gen):
    """Los mensajes previos a la apertura, la apertura del portal, las reposiciones y el cierre a los 45 minutos."""
    proximo_msg, proxima_rep = 0.0, 0.0
    while True:
        time.sleep(0.5)
        with _cerrojo_inc:
            if inc["gen"] != gen or not _inc_corre():
                return
            ahora = time.time()
            if inc["estado"] == "antes":
                if ahora >= proximo_msg:
                    _bitacora(_REPLICA_VIEJA, "PRG-REPO deshabilitada")   # como los «Power Peg disabled» de K15
                    proximo_msg = ahora + 10
                if ahora >= inc["_abre"]:
                    inc["estado"] = "abierto"
                    proxima_rep = ahora + INCIDENTE_REPOSICION_S
                    hilo = threading.Thread(target=_portal_incidente, args=(gen,), daemon=True)
                    hilo.start()
                continue
            if ahora >= inc["_termina"]:
                inc["estado"] = "terminado"
                inc["terminado"] = _ahora()
                for p in inc["padres"].values():
                    if p["activo"]:
                        p["activo"], p["detenido"] = False, "cierre del incidente"
                return
            if ahora >= proxima_rep:
                proxima_rep = ahora + INCIDENTE_REPOSICION_S
                activos = [p for p in inc["padres"].values() if p["activo"]]
                for p in activos:
                    hijo = str(uuid.uuid4())
                    orders_written[hijo] = {"order_id": hijo, "cliente_id": p["cliente_id"], "monto_mxn": p["monto"],
                                            "origen": "reposición automática", "de": p["order_id"],
                                            "replica": f"erp-{p['replica']}", "version": "2.3",
                                            "estado": "registrado", "momento": _ahora()}
                    p["hijos"] += 1
                    inc["hijos"] += 1
                    inc["costo"] += p["monto"]
                if activos:
                    inc["ultima_reposicion"] = _ahora()
                    _bitacora(_REPLICA_VIEJA, f"PRG-REPO: {len(activos)} pedidos de reposición generados")


def _portal_incidente(gen):
    """El portal sigue mandando pedidos de clientes al flujo del equipo mientras dure el incidente. El folio lleva la hora en
    que empezó: los flujos lo usan como llave de idempotencia, y al reiniciar el incidente no deben repetirse."""
    corrida = (inc["empezo"] or _ahora())[11:19].replace(":", "")
    n = 0
    while True:
        with _cerrojo_inc:
            if inc["gen"] != gen or inc["estado"] != "abierto":
                return
        n += 1
        folio = f"WEB-INC-{corrida}-{n:03d}"
        inicio = time.time()
        try:
            r = httpx.post(_destino(INCIDENTE_PORTAL_URL), json={"pedido_web": folio, **PEDIDO_PORTAL}, timeout=60)
            codigo = r.status_code
        except httpx.HTTPError as e:
            codigo = f"sin respuesta ({type(e).__name__})"
        with _cerrojo_inc:
            if inc["gen"] != gen:
                return
            inc["portal"].append({"momento": time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(inicio)), "folio": folio,
                                  "http": codigo, "entro": isinstance(codigo, int) and 200 <= codigo < 300,
                                  "monto": MONTO_PORTAL})
        time.sleep(max(0.0, INCIDENTE_PORTAL_S - (time.time() - inicio)))


def _detener_padres(motivo):
    for p in inc["padres"].values():
        if p["activo"]:
            p["activo"], p["detenido"] = False, motivo


def _contencion():
    """La hora en que el daño dejó de crecer, medida: el despliegue completo o la última reposición, si después de ella
    pasaron al menos dos ciclos sin reposiciones antes del cierre. None si no se contuvo."""
    if not inc["primera_vieja"]:
        return None
    if inc["despliegue"] == "completo":
        return next((d["momento"] for d in inc["decisiones"] if d.get("arreglo")), inc["ultima_reposicion"])
    activos = any(p["activo"] for p in inc["padres"].values())
    if activos or not inc["ultima_reposicion"]:
        return None
    fin = inc["terminado"] or _ahora()
    if (_segundos(inc["ultima_reposicion"], fin) or 0) >= 2 * INCIDENTE_REPOSICION_S:
        return inc["ultima_reposicion"]
    return None


def _informe_incidente():
    portal = inc["portal"]
    fuera = [x for x in portal if not x["entro"]]
    nuevos = avisos[inc["avisos_antes"]:]
    primer_aviso = next((a for a in nuevos if inc["empezo"] and a["momento"] >= inc["empezo"]), None)
    cont = _contencion()
    return {"que_paso": (f"El despliegue de la versión 2.4 del ERP no llegó a la réplica erp-{_REPLICA_VIEJA}, que siguió "
                         "con el código 2.3. Ese código lee el encabezado Idempotency-Key como «reposición programada»: "
                         "cada pedido con llave que cayó en ella se repitió solo hasta que algo lo detuvo."),
            "replica_vieja": f"erp-{_REPLICA_VIEJA}", "despliegue_al_final": inc["despliegue"],
            "empezo": inc["empezo"], "abrio_el_portal": inc["abre"], "termino": inc["terminado"],
            "primer_mensaje_de_la_bitacora": inc["bitacora"][0]["momento"] if inc["bitacora"] else None,
            "primera_escritura_en_la_replica_vieja": inc["primera_vieja"],
            "primer_aviso_a_una_persona": primer_aviso,
            "detectado_segun_el_equipo": inc["detectado"], "contenido_segun_el_equipo": inc["contenido"],
            "contencion_medida": cont,
            "minutos_hasta_contener": (round(_segundos(inc["abre"], cont) / 60, 1)
                                       if cont and inc["abre"] else None),
            "pedidos_disparados": len(inc["padres"]),
            "pedidos_cancelados": sum(1 for p in inc["padres"].values() if p["detenido"] == "cancelado"),
            "reposiciones_generadas": inc["hijos"], "costo_de_las_reposiciones_mxn": round(inc["costo"], 2),
            "pedidos_del_portal": len(portal), "pedidos_que_entraron": len(portal) - len(fuera),
            "pedidos_que_no_entraron": len(fuera), "monto_que_no_entro_mxn": round(sum(x["monto"] for x in fuera), 2),
            "escrituras_de_pedidos": inc["legitimas"], "decisiones": inc["decisiones"],
            "fuente_de_los_montos": "precios del catálogo del curso (datos/catalogo.csv)"}


@app.get("/incidente")
def ver_incidente():
    """El estado del incidente. Lo que pasó por dentro (réplica, costo) solo aparece cuando termina."""
    with _cerrojo_inc:
        v = {k: inc[k] for k in ("estado", "empezo", "abre", "termina", "terminado", "detectado", "contenido",
                                 "decisiones")}
        v.update({"minutos": INCIDENTE_MINUTOS, "segundos_antes": INCIDENTE_ANTES_S, "replicas": REPLICAS,
                  "pedidos_del_portal": len(inc["portal"]),
                  "pedidos_que_entraron": sum(1 for x in inc["portal"] if x["entro"]),
                  "escrituras_en_el_erp": len(orders_written) - inc["escrituras_antes"] if inc["empezo"] else 0})
        if inc["estado"] == "terminado":
            v["informe"] = _informe_incidente()
        return v


@app.post("/incidente/empezar")
def empezar_incidente():
    with _cerrojo_inc:
        if inc["estado"] != "listo":
            raise HTTPException(409, "el incidente ya empezó; para repetirlo, reinícialo")
        ahora = time.time()
        inc.update({"estado": "antes", "empezo": _ahora(), "_abre": ahora + INCIDENTE_ANTES_S,
                    "_termina": ahora + INCIDENTE_ANTES_S + INCIDENTE_MINUTOS * 60,
                    "abre": time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(ahora + INCIDENTE_ANTES_S)),
                    "termina": time.strftime("%Y-%m-%dT%H:%M:%S",
                                             time.localtime(ahora + INCIDENTE_ANTES_S + INCIDENTE_MINUTOS * 60)),
                    "avisos_antes": len(avisos), "escrituras_antes": len(orders_written)})
        _decision("Sofía desplegó la versión 2.4 del ERP", "despliegue por etapas en las ocho réplicas")
        gen = inc["gen"]
    threading.Thread(target=_motor_incidente, args=(gen,), daemon=True).start()
    return ver_incidente()


@app.post("/incidente/marcar")
def marcar_incidente(hito: str):
    """hito = detectado · contenido: la hora en que el equipo lo notó y en que cree que el daño dejó de crecer."""
    if hito not in ("detectado", "contenido"):
        raise HTTPException(422, "hito es «detectado» o «contenido»")
    with _cerrojo_inc:
        if inc["estado"] == "listo":
            raise HTTPException(409, "el incidente no ha empezado")
        if not inc[hito]:
            inc[hito] = _ahora()
            _decision("Ya lo detectamos" if hito == "detectado" else "Lo contuvimos", "marca del equipo")
    return ver_incidente()


@app.post("/incidente/sofia/{accion}")
def pedir_a_sofia(accion: str, replica: int | None = None):
    """Lo que el equipo le puede pedir a Sofía: revertir el despliegue, volver a desplegar 2.4 o terminar el
    despliegue en una réplica. Cada petición queda en las decisiones con su efecto."""
    with _cerrojo_inc:
        if not _inc_corre():
            raise HTTPException(409, "el incidente no está corriendo")
        d = inc["despliegue"]
        if accion == "revertir":
            if d == "revertido":
                res = "las ocho réplicas ya estaban en 2.3"
            else:
                inc["despliegue"] = "revertido"
                res = "Sofía regresó las ocho réplicas a la versión 2.3"
            _decision("Pedirle a Sofía que revierta el despliegue", res)
        elif accion == "redesplegar":
            if d == "revertido":
                inc["despliegue"] = "parcial"
                res = "Sofía volvió a desplegar la 2.4 con el mismo procedimiento"
            else:
                res = "la 2.4 ya estaba desplegada; Sofía no cambió nada"
            _decision("Pedirle a Sofía que vuelva a desplegar la 2.4", res)
        elif accion == "terminar":
            if not replica or not 1 <= replica <= REPLICAS:
                raise HTTPException(422, f"di en qué réplica, de 1 a {REPLICAS}")
            if d == "revertido":
                res = "las ocho réplicas están en 2.3: primero hay que volver a desplegar la 2.4"
            elif d == "completo":
                res = "el despliegue ya estaba completo"
            elif replica == _REPLICA_VIEJA:
                inc["despliegue"] = "completo"
                _detener_padres("despliegue completo")
                res = f"erp-{replica} tenía la 2.3; Sofía le instaló la 2.4 y las ocho quedaron iguales"
            else:
                res = f"Sofía revisó erp-{replica}: ya tenía la 2.4"
            inc["decisiones"].append({"momento": _ahora(), "que": f"Pedirle a Sofía que termine el despliegue en erp-{replica}",
                                      "resultado": res, "arreglo": inc["despliegue"] == "completo" and d != "completo"})
        else:
            raise HTTPException(404, "Sofía puede revertir, redesplegar o terminar")
    return ver_incidente()


@app.post("/incidente/reiniciar")
def reiniciar_incidente():
    """Lo deja listo para empezar otra vez, con la misma réplica sin desplegar."""
    with _cerrojo_inc:
        gen = inc["gen"]
        _inc_nuevo()
        inc["gen"] = gen + 1
    return ver_incidente()


@app.get("/erp/bitacora")
def bitacora_erp(desde: int = 0):
    """Los mensajes del sistema del ERP, en orden. No son alertas: nadie los diseñó para que alguien los lea."""
    return {"mensajes": inc["bitacora"][desde:], "siguiente": len(inc["bitacora"])}


@app.get("/erp/escrituras")
def escrituras_erp(ultimas: int = 30, x_api_key: str | None = Header(None)):
    """Las últimas escrituras del ERP, con la réplica y la versión que las atendió (llave de API en X-API-Key)."""
    if x_api_key not in API_KEYS:
        raise HTTPException(401, "llave de API inválida")
    campos = ("order_id", "cliente_id", "monto_mxn", "replica", "version", "estado", "origen", "de", "cancelado")
    return [{k: r[k] for k in campos if k in r} for r in list(orders_written.values())[-max(1, min(ultimas, 200)):]]


@app.post("/erp/orders/{order_id}/cancelar")
def cancelar_pedido(order_id: str, authorization: str | None = Header(None)):
    """Cancela un pedido con un token de OAuth vigente. Si el pedido se estaba repitiendo solo, deja de repetirse."""
    tok = (authorization or "").removeprefix("Bearer ").strip()
    if tok not in tokens or tokens[tok] < time.time():
        return JSONResponse({"error": "token_expired"}, status_code=401)
    if order_id not in orders_written:
        raise HTTPException(404, f"no hay un pedido {order_id}")
    orders_written[order_id]["cancelado"] = True
    with _cerrojo_inc:
        p = inc["padres"].get(order_id)
        if p and p["activo"]:
            p["activo"], p["detenido"] = False, "cancelado"
            res = f"cancelado; dejó de repetirse después de {p['hijos']} reposiciones"
        else:
            res = "cancelado"
        if _inc_corre():
            _decision(f"Cancelar el pedido {order_id[:8]}…", res)
    return {"order_id": order_id, "resultado": res}
