import asyncio
import hashlib
import io
import json
import math
import os
import ssl
import threading
import time
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import httpx
import matplotlib
matplotlib.use("Agg")
import matplotlib.dates as mdates
import matplotlib.pyplot as plt
import paho.mqtt.client as mqtt
from influxdb_client import InfluxDBClient, Point
from influxdb_client.client.write_api import SYNCHRONOUS
from supabase import create_client
from telegram import BotCommand, InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.error import BadRequest, TelegramError
from telegram.ext import (
    ApplicationBuilder,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

# --- Variables de entorno ---
TELEGRAM_TOKEN = os.environ["TELEGRAM_TOKEN"]
SUPABASE_URL = os.environ["SUPABASE_URL"]
SUPABASE_KEY = os.environ["SUPABASE_KEY"]
INFLUX_URL = os.environ["INFLUX_URL"]
INFLUX_ORG = os.environ["INFLUX_ORG"]
INFLUX_BUCKET = os.environ["INFLUX_BUCKET"]
INFLUX_TOKEN = os.environ["INFLUX_TOKEN"]

MQTT_HOST = os.environ.get("MQTT_HOST", "he24078e.ala.us-east-1.emqxsl.com")
MQTT_PORT = int(os.environ.get("MQTT_PORT", "8883"))
MQTT_USER = os.environ.get("MQTT_USER", "admin_miaura")
MQTT_PASS = os.environ["MQTT_PASS"]

TZ_EC = timezone(timedelta(hours=-5))  # Hora de Ecuador (UTC-5)
COOLDOWN_ALERTA_SEG = 6 * 3600         # 6 horas entre alertas repetidas
DIAS_CALIBRACION = 7
TIMEOUT_COLLAR_SEG = 120               # > 2 min sin paquetes = collar sin señal actual
RENDER_EXTERNAL_URL = os.environ.get("RENDER_EXTERNAL_URL", "").strip()
WEBHOOK_PATH = "/webhook/" + hashlib.sha256(TELEGRAM_TOKEN.encode("utf-8")).hexdigest()[:24]

# --- Clientes de Bases de Datos ---
supabase = create_client(SUPABASE_URL, SUPABASE_KEY)
influx = InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG)
write_api = influx.write_api(write_options=SYNCHRONOUS)
query_api = influx.query_api()

# --- Estado en memoria ---
estado_usuario = {}       # {chat_id: {"accion": "..."}}
ultimas_alertas = {}      # {(gw_id, clave): timestamp}
resumen_enviado_dia = {}  # {gw_id: "YYYY-MM-DD"}
estado_gateways = {}      # {gw_id: {"online": bool, "ultimo_ts": float}}
mensajes_estado_gw = {}   # {gw_id: (chat_id, message_id)}

tg_app = None
tg_loop = None

MARKUP_ACCESO_RAPIDO = {
    "inline_keyboard": [
        [
            {"text": "📊 Estado de Hoy", "callback_data": "menu_estado"},
            {"text": "🐾 Menú Principal", "callback_data": "volver_menu"},
        ]
    ]
}

MARKUP_RESUMEN_DIARIO = {
    "inline_keyboard": [
        [
            {"text": "📈 Gráfica 24 h", "callback_data": "menu_grafica"},
            {"text": "🩺 Contraste Clínico", "callback_data": "menu_contraste"},
        ],
        [
            {"text": "🔄 Actualizar", "callback_data": "menu_estado"},
            {"text": "🐾 Menú Principal", "callback_data": "volver_menu"},
        ],
    ]
}


# --- 1. Servidor HTTP + Receptor Webhook para Render ---
class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-type", "text/plain; charset=utf-8")
        self.end_headers()
        self.wfile.write(b"MiauRA backend activo")

    def do_POST(self):
        if self.path == WEBHOOK_PATH and tg_app is not None and tg_loop is not None:
            try:
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length)
                data = json.loads(raw.decode("utf-8"))
                update = Update.de_json(data, tg_app.bot)
                asyncio.run_coroutine_threadsafe(tg_app.process_update(update), tg_loop)
            except Exception as e:
                print("Error procesando webhook de Telegram:", e)
            self.send_response(200)
            self.send_header("Content-type", "application/json")
            self.end_headers()
            self.wfile.write(b'{"ok":true}')
            return

        self.send_response(404)
        self.end_headers()

    def log_message(self, format, *args):
        return


def start_http_server():
    port = int(os.environ.get("PORT", "10000"))
    server = ThreadingHTTPServer(("0.0.0.0", port), HealthHandler)
    print(f"Servidor HTTP escuchando en el puerto {port}")
    server.serve_forever()


def keepalive_render():
    if not RENDER_EXTERNAL_URL:
        return
    url = RENDER_EXTERNAL_URL.rstrip("/") + "/"
    while True:
        time.sleep(600)  # Cada 10 minutos
        try:
            httpx.get(url, timeout=10)
        except Exception:
            pass


# --- Utilidades de formato y Telegram ---
def esc_md(texto: str) -> str:
    for ch in ("_", "*", "`", "["):
        texto = texto.replace(ch, f"\\{ch}")
    return texto


def porcentaje_bateria(voltaje: float) -> int:
    # Estimación lineal para LiPo 1S (3.30 V = 0%, 4.20 V = 100%)
    pct = int(round((voltaje - 3.30) / (4.20 - 3.30) * 100))
    return max(0, min(100, pct))


def etiqueta_actividad(rms):
    if rms is None:
        return "Sin datos"
    if rms < 0.15:
        return "😴 Reposo"
    if rms < 0.60:
        return "🐾 Tranquilo"
    if rms < 1.50:
        return "🟢 Normal"
    return "⚡ Muy activo"


def formatear_hace(ts_utc: datetime | float | None) -> str:
    if ts_utc is None:
        return "sin lecturas"
    ahora = time.time()
    ts_seg = ts_utc.timestamp() if isinstance(ts_utc, datetime) else float(ts_utc)
    diff = max(0, int(ahora - ts_seg))
    if diff < 60:
        return f"hace {diff} s"
    if diff < 3600:
        return f"hace {diff // 60} min"
    if diff < 86400:
        return f"hace {diff // 3600} h"
    return f"hace {diff // 86400} d"


def texto_estado_gateway(gw_id: str) -> str:
    info = estado_gateways.get(gw_id)
    if not info:
        return "⚪ Sin señal aún"
    if not info["online"]:
        return f"🔴 Offline ({formatear_hace(info['ultimo_ts'])})"
    return f"🟢 Online · 🕒 {formatear_hace(info['ultimo_ts'])}"


def enviar_alerta_telegram(chat_id: int, texto: str, clave_antispam=None, parse_mode=None, reply_markup=None):
    ahora = time.time()
    if clave_antispam:
        ultimo = ultimas_alertas.get(clave_antispam, 0)
        if ahora - ultimo < COOLDOWN_ALERTA_SEG:
            return None
        ultimas_alertas[clave_antispam] = ahora

    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    body = {
        "chat_id": chat_id,
        "text": texto,
        "reply_markup": reply_markup if reply_markup is not None else MARKUP_ACCESO_RAPIDO,
    }
    if parse_mode:
        body["parse_mode"] = parse_mode
    try:
        resp = httpx.post(url, json=body, timeout=10)
        data = resp.json()
        if data.get("ok") and data.get("result"):
            return data["result"].get("message_id")
    except Exception as e:
        print("Error enviando alerta a Telegram:", e)
    return None


def borrar_mensaje_telegram(chat_id: int, message_id: int):
    if not chat_id or not message_id:
        return
    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/deleteMessage"
    try:
        httpx.post(url, json={"chat_id": chat_id, "message_id": message_id}, timeout=10)
    except Exception as e:
        print("Error borrando mensaje en Telegram:", e)


async def editar_o_enviar(query, texto: str, reply_markup=None, parse_mode="Markdown"):
    msg = query.message
    es_foto = bool(getattr(msg, "photo", None))
    es_mensaje_viejo = False
    if getattr(msg, "date", None) is not None:
        es_mensaje_viejo = (time.time() - msg.date.timestamp()) > 600  # > 10 min

    # Si el botón estaba en una foto o en un mensaje viejo enterrado arriba, mandar tarjeta nueva abajo
    if not es_foto and not es_mensaje_viejo:
        try:
            await query.edit_message_text(texto, parse_mode=parse_mode, reply_markup=reply_markup)
            return
        except BadRequest as e:
            if "Message is not modified" in str(e):
                return
        except TelegramError:
            pass

    try:
        await msg.reply_text(texto, parse_mode=parse_mode, reply_markup=reply_markup)
    except TelegramError:
        await msg.reply_text(texto, reply_markup=reply_markup)


def obtener_chat_id(gw_id: str):
    res = supabase.table("gateways_usuarios").select("chat_id").eq("gw_id", gw_id).execute()
    if res.data and res.data[0]["chat_id"]:
        return res.data[0]["chat_id"]
    return None


def obtener_mascota_activa(tag_id: str):
    if not tag_id or tag_id == "desconocido":
        return None
    res = (
        supabase.table("mascotas_tags")
        .select("mascota_id, nombre_gato, gw_id, creado_en")
        .eq("tag_id", tag_id)
        .eq("estado", "activo")
        .execute()
    )
    return res.data[0] if res.data else None


def consultar_resumen_24h(gw_id: str, mascota_id=None):
    filtro_mascota = f'|> filter(fn: (r) => r.mascota_id == "{mascota_id}")' if mascota_id else ""

    q_zonas = f'''
    from(bucket: "{INFLUX_BUCKET}")
      |> range(start: -24h)
      |> filter(fn: (r) => r._measurement == "eventos_zona" and r.gw_id == "{gw_id}" and r._field == "visita")
      {filtro_mascota}
      |> group(columns: ["tipo_zona"])
      |> sum()
    '''
    q_act = f'''
    from(bucket: "{INFLUX_BUCKET}")
      |> range(start: -24h)
      |> filter(fn: (r) => r._measurement == "actividad_collar" and r.gw_id == "{gw_id}" and r._field == "actividad_rms")
      {filtro_mascota}
      |> mean()
    '''
    q_pico = f'''
    from(bucket: "{INFLUX_BUCKET}")
      |> range(start: -24h)
      |> filter(fn: (r) => r._measurement == "actividad_collar" and r.gw_id == "{gw_id}" and r._field == "pico_g")
      {filtro_mascota}
      |> max()
    '''
    q_ultimo = f'''
    from(bucket: "{INFLUX_BUCKET}")
      |> range(start: -24h)
      |> filter(fn: (r) => r._measurement == "actividad_collar" and r.gw_id == "{gw_id}")
      {filtro_mascota}
      |> last()
    '''
    q_srr = f'''
    from(bucket: "{INFLUX_BUCKET}")
      |> range(start: -24h)
      |> filter(fn: (r) => r._measurement == "eventos_zona" and r.gw_id == "{gw_id}" and r._field == "srr_rpm")
      {filtro_mascota}
      |> mean()
    '''
    q_dur_media = f'''
    from(bucket: "{INFLUX_BUCKET}")
      |> range(start: -24h)
      |> filter(fn: (r) => r._measurement == "eventos_zona" and r.gw_id == "{gw_id}" and r._field == "duracion_seg")
      {filtro_mascota}
      |> group(columns: ["tipo_zona"])
      |> mean()
    '''
    q_dur_total = f'''
    from(bucket: "{INFLUX_BUCKET}")
      |> range(start: -24h)
      |> filter(fn: (r) => r._measurement == "eventos_zona" and r.gw_id == "{gw_id}" and r._field == "duracion_seg")
      {filtro_mascota}
      |> group(columns: ["tipo_zona"])
      |> sum()
    '''

    zonas = {"arenero": 0, "comedero": 0, "bebedero": 0, "cama": 0}
    dur_media = {"arenero": 0.0, "comedero": 0.0, "bebedero": 0.0, "cama": 0.0}
    dur_total = {"arenero": 0, "comedero": 0, "bebedero": 0, "cama": 0}
    act_media = None
    pico_max = None
    srr_media = None
    ultimo = {"bateria_v": None, "rssi": None, "actividad_rms": None, "pico_g": None, "hora": None}

    try:
        for table in query_api.query(q_zonas, org=INFLUX_ORG):
            for r in table.records:
                z = r.values.get("tipo_zona")
                if z in zonas:
                    zonas[z] = int(r.get_value() or 0)

        for table in query_api.query(q_dur_media, org=INFLUX_ORG):
            for r in table.records:
                z = r.values.get("tipo_zona")
                if z in dur_media and r.get_value() is not None:
                    dur_media[z] = float(r.get_value())

        for table in query_api.query(q_dur_total, org=INFLUX_ORG):
            for r in table.records:
                z = r.values.get("tipo_zona")
                if z in dur_total and r.get_value() is not None:
                    dur_total[z] = int(round(float(r.get_value())))

        for table in query_api.query(q_act, org=INFLUX_ORG):
            for r in table.records:
                act_media = float(r.get_value())

        for table in query_api.query(q_pico, org=INFLUX_ORG):
            for r in table.records:
                pico_max = float(r.get_value())

        for table in query_api.query(q_ultimo, org=INFLUX_ORG):
            for r in table.records:
                campo = r.get_field()
                if campo in ultimo:
                    ultimo[campo] = r.get_value()
                if r.get_time() and (ultimo["hora"] is None or r.get_time() > ultimo["hora"]):
                    ultimo["hora"] = r.get_time()

        for table in query_api.query(q_srr, org=INFLUX_ORG):
            for r in table.records:
                if r.get_value() is not None:
                    srr_media = float(r.get_value())
    except Exception as e:
        print("Error consultando InfluxDB:", e)

    return zonas, dur_media, dur_total, act_media, pico_max, ultimo, srr_media


def formatear_chip_zona(icono: str, etiqueta: str, visitas: int, seg_medio: float, seg_total: int, es_cama=False) -> str:
    if visitas <= 0:
        return f"{icono} {etiqueta} `0`"
    if es_cama and seg_total > 0:
        if seg_total >= 3600:
            return f"{icono} {etiqueta} `{visitas}` (`{seg_total / 3600:.1f}h`)"
        return f"{icono} {etiqueta} `{visitas}` (`{max(1, seg_total // 60)}m`)"
    if seg_medio > 0:
        return f"{icono} {etiqueta} `{visitas}` (`~{int(round(seg_medio))}s`)"
    return f"{icono} {etiqueta} `{visitas}`"


def _media_y_std(valores: list[float]) -> tuple[float | None, float | None]:
    if not valores:
        return None, None
    n = len(valores)
    m = sum(valores) / n
    if n < 2:
        return m, 0.0
    var = sum((x - m) ** 2 for x in valores) / n
    return m, math.sqrt(var)


def consultar_linea_base_7d(gw_id: str, mascota_id) -> dict:
    filtro_m = f'|> filter(fn: (r) => r.mascota_id == "{mascota_id}")' if mascota_id else ""
    base = {
        "visitas_7d_total": {"arenero": 0, "comedero": 0, "bebedero": 0, "cama": 0},
        "visitas_diarias": {"arenero": [], "comedero": [], "bebedero": [], "cama": []},
        "dur_arenero": [],
        "rms_diario": [],
        "srr_lecturas": [],
    }

    q_vis_dia = f'''
    from(bucket: "{INFLUX_BUCKET}")
      |> range(start: -7d)
      |> filter(fn: (r) => r._measurement == "eventos_zona" and r.gw_id == "{gw_id}" and r._field == "visita")
      {filtro_m}
      |> group(columns: ["tipo_zona"])
      |> aggregateWindow(every: 1d, fn: sum, createEmpty: false)
    '''
    q_dur_are = f'''
    from(bucket: "{INFLUX_BUCKET}")
      |> range(start: -7d)
      |> filter(fn: (r) => r._measurement == "eventos_zona" and r.gw_id == "{gw_id}" and r.tipo_zona == "arenero" and r._field == "duracion_seg")
      {filtro_m}
    '''
    q_rms_dia = f'''
    from(bucket: "{INFLUX_BUCKET}")
      |> range(start: -7d)
      |> filter(fn: (r) => r._measurement == "actividad_collar" and r.gw_id == "{gw_id}" and r._field == "actividad_rms")
      {filtro_m}
      |> aggregateWindow(every: 1d, fn: mean, createEmpty: false)
    '''
    q_srr_7d = f'''
    from(bucket: "{INFLUX_BUCKET}")
      |> range(start: -7d)
      |> filter(fn: (r) => r._measurement == "eventos_zona" and r.gw_id == "{gw_id}" and r._field == "srr_rpm")
      {filtro_m}
    '''

    try:
        for table in query_api.query(q_vis_dia, org=INFLUX_ORG):
            for r in table.records:
                z = r.values.get("tipo_zona")
                val = r.get_value()
                if z in base["visitas_diarias"] and val is not None:
                    v = float(val)
                    base["visitas_diarias"][z].append(v)
                    base["visitas_7d_total"][z] += int(v)

        for table in query_api.query(q_dur_are, org=INFLUX_ORG):
            for r in table.records:
                if r.get_value() is not None and float(r.get_value()) > 0:
                    base["dur_arenero"].append(float(r.get_value()))

        for table in query_api.query(q_rms_dia, org=INFLUX_ORG):
            for r in table.records:
                if r.get_value() is not None:
                    base["rms_diario"].append(float(r.get_value()))

        for table in query_api.query(q_srr_7d, org=INFLUX_ORG):
            for r in table.records:
                if r.get_value() is not None and float(r.get_value()) > 0:
                    base["srr_lecturas"].append(float(r.get_value()))
    except Exception as e:
        print("Error consultando línea base 7d:", e)

    return base


def _evaluar_contraste(hoy_val, min_clin, max_clin, media_g, std_g, unidad="") -> str:
    if hoy_val is None:
        return "⚪ Sin lecturas hoy"
    fuera_clinico = (min_clin is not None and hoy_val < min_clin) or (max_clin is not None and hoy_val > max_clin)
    if fuera_clinico:
        return f"🔴 Fuera de rango clínico (`{hoy_val}{unidad}`)"
    if media_g is not None and media_g > 0:
        umbral_desv = max(1.8 * (std_g or 0.0), 0.35 * media_g)
        if abs(hoy_val - media_g) > umbral_desv:
            pct = ((hoy_val - media_g) / media_g) * 100.0
            signo = "+" if pct >= 0 else ""
            return f"🟡 Atípico vs. su rutina (`{signo}{pct:.0f}%`)"
    return "🟢 Dentro de rango normal"


def construir_contraste_clinico(gw_id: str) -> str:
    mascotas = (
        supabase.table("mascotas_tags")
        .select("mascota_id, nombre_gato, tag_id, creado_en")
        .eq("gw_id", gw_id)
        .eq("estado", "activo")
        .execute()
    ).data or []

    if not mascotas:
        return "🩺 *Contraste Clínico*\nRegistra primero una mascota para comparar su rutina aprendida contra los rangos veterinarios."

    lineas = [
        "🩺 *Contraste: Literatura Veterinaria vs. Rutina del Gato*",
        f"📡 Gateway `{gw_id}` · Ventana base: `últimos 7 días`",
    ]

    for m in mascotas:
        m_id = m["mascota_id"]
        nombre = esc_md(m["nombre_gato"])
        zonas, dur_m, _, act_hoy, _, _, srr_hoy = consultar_resumen_24h(gw_id, m_id)
        base = consultar_linea_base_7d(gw_id, m_id)

        are_m, are_sd = _media_y_std(base["visitas_diarias"]["arenero"])
        dur_m7, dur_sd7 = _media_y_std(base["dur_arenero"])
        com_m, com_sd = _media_y_std(base["visitas_diarias"]["comedero"])
        beb_m, beb_sd = _media_y_std(base["visitas_diarias"]["bebedero"])
        srr_m, srr_sd = _media_y_std(base["srr_lecturas"])
        rms_m, rms_sd = _media_y_std(base["rms_diario"])

        lineas.append(f"\n🐱 *{nombre}* (`{m['tag_id']}`)")

        # 1. Arenero (frecuencia)
        txt_base_are = f"`{are_m:.1f}±{are_sd:.1f}/d`" if are_m is not None else "`aprendiendo`"
        est_are = _evaluar_contraste(
            zonas["arenero"] if base["visitas_7d_total"]["arenero"] > 0 or zonas["arenero"] > 0 else None,
            1, 6, are_m, are_sd,
        )
        lineas.append(f"• *Arenero (visitas):* Ref `2–5/d` | Base {txt_base_are} | Hoy `{zonas['arenero']}` → {est_are}")

        # 2. Arenero (duración por visita)
        dur_hoy = round(dur_m["arenero"]) if zonas["arenero"] > 0 else None
        txt_base_dur = f"`{dur_m7:.0f}±{dur_sd7:.0f}s`" if dur_m7 is not None else "`aprendiendo`"
        txt_hoy_dur = f"`{dur_hoy}s`" if dur_hoy is not None else "`--`"
        est_dur = _evaluar_contraste(dur_hoy, 10, 180, dur_m7, dur_sd7, "s")
        lineas.append(f"• *Tiempo Arenero:* Ref `30–120s` | Base {txt_base_dur} | Hoy {txt_hoy_dur} → {est_dur}")

        # 3. Comedero
        txt_base_com = f"`{com_m:.1f}±{com_sd:.1f}/d`" if com_m is not None else "`aprendiendo`"
        est_com = _evaluar_contraste(
            zonas["comedero"] if base["visitas_7d_total"]["comedero"] > 0 or zonas["comedero"] > 0 else None,
            2, 20, com_m, com_sd,
        )
        lineas.append(f"• *Comedero:* Ref `4–16/d` | Base {txt_base_com} | Hoy `{zonas['comedero']}` → {est_com}")

        # 4. Bebedero
        txt_base_beb = f"`{beb_m:.1f}±{beb_sd:.1f}/d`" if beb_m is not None else "`aprendiendo`"
        est_beb = _evaluar_contraste(
            zonas["bebedero"] if base["visitas_7d_total"]["bebedero"] > 0 or zonas["bebedero"] > 0 else None,
            1, 15, beb_m, beb_sd,
        )
        lineas.append(f"• *Bebedero:* Ref `3–10/d` | Base {txt_base_beb} | Hoy `{zonas['bebedero']}` → {est_beb}")

        # 5. SRR (Cama)
        txt_base_srr = f"`{srr_m:.1f}±{srr_sd:.1f}`" if srr_m is not None else "`aprendiendo`"
        txt_hoy_srr = f"`{srr_hoy:.1f} rpm`" if srr_hoy is not None else "`--`"
        est_srr = _evaluar_contraste(round(srr_hoy, 1) if srr_hoy is not None else None, 12, 30, srr_m, srr_sd, " rpm")
        lineas.append(f"• *SRR (Cama):* Ref `15–30 rpm` | Base {txt_base_srr} | Hoy {txt_hoy_srr} → {est_srr}")

        # 6. Actividad dinámica (RMS)
        txt_base_rms = f"`{rms_m:.2f}±{rms_sd:.2f}`" if rms_m is not None else "`aprendiendo`"
        txt_hoy_rms = f"`{act_hoy:.2f} g`" if act_hoy is not None else "`--`"
        est_rms = _evaluar_contraste(round(act_hoy, 2) if act_hoy is not None else None, None, None, rms_m, rms_sd, " g")
        lineas.append(f"• *Actividad RMS:* Propia del gato | Base {txt_base_rms} | Hoy {txt_hoy_rms} → {est_rms}")

    lineas.append("\n_🟢 Normal | 🟡 Cambio sutil en su rutina (enmascaramiento) | 🔴 Supera umbral clínico_")
    return "\n".join(lineas)


def generar_grafica_24h(gw_id: str) -> tuple[io.BytesIO, str]:
    mascotas = (
        supabase.table("mascotas_tags")
        .select("mascota_id, nombre_gato, tag_id")
        .eq("gw_id", gw_id)
        .eq("estado", "activo")
        .execute()
    ).data or []

    mascota_obj = mascotas[0] if mascotas else None
    m_id = mascota_obj["mascota_id"] if mascota_obj else None
    titulo_gato = f"{mascota_obj['nombre_gato']} ({mascota_obj['tag_id']})" if mascota_obj else gw_id
    filtro_m = f'|> filter(fn: (r) => r.mascota_id == "{m_id}")' if m_id else ""

    q_rms_hora = f'''
    from(bucket: "{INFLUX_BUCKET}")
      |> range(start: -24h)
      |> filter(fn: (r) => r._measurement == "actividad_collar" and r.gw_id == "{gw_id}" and r._field == "actividad_rms")
      {filtro_m}
      |> aggregateWindow(every: 1h, fn: mean, createEmpty: false)
    '''
    q_srr_hora = f'''
    from(bucket: "{INFLUX_BUCKET}")
      |> range(start: -24h)
      |> filter(fn: (r) => r._measurement == "eventos_zona" and r.gw_id == "{gw_id}" and r._field == "srr_rpm")
      {filtro_m}
      |> aggregateWindow(every: 1h, fn: mean, createEmpty: false)
    '''

    tiempos_rms, vals_rms = [], []
    tiempos_srr, vals_srr = [], []

    try:
        for table in query_api.query(q_rms_hora, org=INFLUX_ORG):
            for r in table.records:
                if r.get_time() and r.get_value() is not None:
                    tiempos_rms.append(r.get_time().astimezone(TZ_EC))
                    vals_rms.append(float(r.get_value()))

        for table in query_api.query(q_srr_hora, org=INFLUX_ORG):
            for r in table.records:
                if r.get_time() and r.get_value() is not None:
                    tiempos_srr.append(r.get_time().astimezone(TZ_EC))
                    vals_srr.append(float(r.get_value()))
    except Exception as e:
        print("Error consultando serie horaria:", e)

    zonas, dur_media, dur_total, act_media, _, _, srr_media = consultar_resumen_24h(gw_id, m_id)

    fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(8.2, 6.4), facecolor="#0f172a")
    fig.subplots_adjust(hspace=0.42, top=0.90, bottom=0.10, left=0.10, right=0.90)
    fig.suptitle(f"MiauRA · Reporte Visual 24 h — {titulo_gato}", color="#f8fafc", fontsize=13, fontweight="bold")

    # --- Panel 1: Actividad horaria (RMS) y SRR ---
    ax1.set_facecolor("#1e293b")
    for sp in ax1.spines.values():
        sp.set_color("#334155")
    ax1.tick_params(colors="#cbd5e1", labelsize=9)
    ax1.grid(True, linestyle="--", alpha=0.25, color="#94a3b8")

    if tiempos_rms:
        ax1.plot(tiempos_rms, vals_rms, color="#38bdf8", marker="o", linewidth=2.2, markersize=5, label="Actividad (RMS g)")
        ax1.fill_between(tiempos_rms, vals_rms, color="#38bdf8", alpha=0.15)
        ax1.xaxis.set_major_formatter(mdates.DateFormatter("%H:%M", tz=TZ_EC))
        ax1.set_ylabel("Actividad (RMS g)", color="#38bdf8", fontsize=10)
    else:
        ax1.text(0.5, 0.5, "Sin lecturas horarias del collar en las últimas 24 h",
                 transform=ax1.transAxes, ha="center", va="center", color="#94a3b8", fontsize=10)
        ax1.set_ylabel("Actividad (RMS g)", color="#38bdf8", fontsize=10)

    if tiempos_srr:
        ax1_b = ax1.twinx()
        ax1_b.plot(tiempos_srr, vals_srr, color="#f472b6", marker="s", linewidth=1.8, markersize=5, label="SRR (rpm)")
        ax1_b.axhline(30, color="#ef4444", linestyle=":", linewidth=1.2, label="Límite SRR (30 rpm)")
        ax1_b.set_ylabel("Respiración SRR (rpm)", color="#f472b6", fontsize=10)
        ax1_b.tick_params(colors="#f472b6", labelsize=9)
        for sp in ax1_b.spines.values():
            sp.set_color("#334155")

    ax1.set_title("Curva Horaria de Actividad y Respiración (UTC-5)", color="#e2e8f0", fontsize=10.5, pad=8)

    # --- Panel 2: Visitas por Zona vs. Referencia Clínica ---
    ax2.set_facecolor("#1e293b")
    for sp in ax2.spines.values():
        sp.set_color("#334155")
    ax2.tick_params(colors="#cbd5e1", labelsize=9.5)
    ax2.grid(True, axis="y", linestyle="--", alpha=0.25, color="#94a3b8")

    etiquetas = [
        "Arenero\n(ref: 2-5/d)",
        "Comedero\n(ref: 4-16/d)",
        "Bebedero\n(ref: 3-10/d)",
        "Cama\n(descansos)",
    ]
    conteos = [zonas["arenero"], zonas["comedero"], zonas["bebedero"], zonas["cama"]]
    colores = ["#fbbf24", "#4ade80", "#38bdf8", "#a78bfa"]

    barras = ax2.bar(etiquetas, conteos, color=colores, width=0.52, edgecolor="#0f172a", linewidth=1.2)
    max_y = max(max(conteos) + 2, 6)
    ax2.set_ylim(0, max_y)
    ax2.set_ylabel("Visitas (24 h)", color="#e2e8f0", fontsize=10)
    ax2.set_title("Frecuencia por Estación y Permanencia Media", color="#e2e8f0", fontsize=10.5, pad=8)

    claves_z = ["arenero", "comedero", "bebedero", "cama"]
    for bar, clave, v in zip(barras, claves_z, conteos):
        extra = ""
        if v > 0:
            if clave == "cama" and dur_total["cama"] > 0:
                extra = f" ({max(1, dur_total['cama'] // 60)}m)"
            elif dur_media[clave] > 0:
                extra = f" (~{int(round(dur_media[clave]))}s)"
        ax2.text(
            bar.get_x() + bar.get_width() / 2.0,
            bar.get_height() + 0.18,
            f"{v}{extra}",
            ha="center",
            va="bottom",
            color="#f8fafc",
            fontsize=9.5,
            fontweight="bold",
        )

    buf = io.BytesIO()
    fig.savefig(buf, format="png", dpi=145)
    plt.close(fig)
    buf.seek(0)

    act_str = f"`{act_media:.2f} g`" if act_media is not None else "`sin datos`"
    srr_str = f" · SRR `{srr_media:.1f} rpm`" if srr_media is not None else ""
    caption = (
        f"📈 *Resumen Visual 24 h — {esc_md(titulo_gato)}*\n"
        f"• Actividad media: {act_str}{srr_str}\n"
        f"• Arenero `{zonas['arenero']}` · Comedero `{zonas['comedero']}` · "
        f"Bebedero `{zonas['bebedero']}` · Cama `{zonas['cama']}`"
    )
    return buf, caption


def construir_reporte_estado(gw_id: str, titulo: str = "📊 *Estado de Hoy (24 h)*") -> str:
    mascotas = (
        supabase.table("mascotas_tags")
        .select("mascota_id, nombre_gato, tag_id, creado_en")
        .eq("gw_id", gw_id)
        .eq("estado", "activo")
        .execute()
    ).data or []

    hora_ec = datetime.now(TZ_EC).strftime("%H:%M")
    lineas = [
        f"{titulo}",
        f"📡 Gateway `{gw_id}`: {texto_estado_gateway(gw_id)}",
        f"🕒 Actualizado: `{hora_ec}`",
    ]

    if mascotas:
        for m in mascotas:
            zonas, dur_media, dur_total, act_media, pico_max, ultimo, srr_media = consultar_resumen_24h(gw_id, m["mascota_id"])
            nombre = esc_md(m["nombre_gato"])
            tag = m["tag_id"]
            creado = datetime.fromisoformat(m["creado_en"].replace("Z", "+00:00"))
            dias = (datetime.now(timezone.utc) - creado).days
            fase = f"⏳ Calibrando ({dias + 1}/{DIAS_CALIBRACION} d)" if dias < DIAS_CALIBRACION else "🛡️ Monitoreo activo"

            lineas.append(f"\n🐱 *{nombre}* (`{tag}`) · {fase}")

            if ultimo["bateria_v"] is not None:
                bat_v = float(ultimo["bateria_v"])
                bat_pct = porcentaje_bateria(bat_v)
                edad_seg = (
                    (time.time() - ultimo["hora"].timestamp())
                    if ultimo["hora"] is not None
                    else 999999
                )
                gw_offline = (gw_id in estado_gateways and not estado_gateways[gw_id]["online"])
                collar_activo = (edad_seg <= TIMEOUT_COLLAR_SEG) and not gw_offline

                if collar_activo:
                    rssi_txt = f"`{int(ultimo['rssi'])} dBm`" if ultimo["rssi"] is not None else "`N/D`"
                    lineas.append(f"• Collar: 🟢 En línea ({formatear_hace(ultimo['hora'])}) · Señal: {rssi_txt}")
                    lineas.append(f"• Batería: 🔋 `{bat_v:.2f} V` ({bat_pct}%)")
                else:
                    lineas.append(f"• Collar: 🔴 Sin señal actual (último paquete {formatear_hace(ultimo['hora'])})")
                    lineas.append(f"• Última batería: 🔋 `{bat_v:.2f} V` ({bat_pct}%)")
            else:
                lineas.append("• Collar: ⚪ Sin lecturas en las últimas 24 h")

            if act_media is not None:
                pico_txt = f" · Pico máx `{pico_max:.2f} g`" if pico_max is not None else ""
                lineas.append(f"• Actividad: `{act_media:.2f} RMS` ({etiqueta_actividad(act_media)}{pico_txt})")
            else:
                lineas.append("• Actividad: sin datos aún")

            if srr_media is not None:
                lineas.append(f"• Respiración reposo (SRR): 🫁 `{srr_media:.1f} rpm`")

            lineas.append(
                "• Zonas: "
                + " · ".join([
                    formatear_chip_zona("🪣", "Arenero", zonas["arenero"], dur_media["arenero"], dur_total["arenero"]),
                    formatear_chip_zona("🍽️", "Comedero", zonas["comedero"], dur_media["comedero"], dur_total["comedero"]),
                    formatear_chip_zona("💧", "Bebedero", zonas["bebedero"], dur_media["bebedero"], dur_total["bebedero"]),
                    formatear_chip_zona("🛏️", "Cama", zonas["cama"], dur_media["cama"], dur_total["cama"], es_cama=True),
                ])
            )
    else:
        zonas, dur_media, dur_total, act_media, pico_max, ultimo, srr_media = consultar_resumen_24h(gw_id)
        lineas.append("\n_No tienes gatos registrados todavía (usa «Registrar Gato»)._")
        if ultimo["bateria_v"] is not None:
            bat_v = float(ultimo["bateria_v"])
            lineas.append(
                f"• Última batería recibida: 🔋 `{bat_v:.2f} V` ({porcentaje_bateria(bat_v)}%) · "
                f"{formatear_hace(ultimo['hora'])}"
            )
        act_txt = f"`{act_media:.2f} RMS` ({etiqueta_actividad(act_media)})" if act_media is not None else "sin datos aún"
        lineas.append(f"• Actividad general: {act_txt}")
        if srr_media is not None:
            lineas.append(f"• Respiración reposo (SRR): 🫁 `{srr_media:.1f} rpm`")
        lineas.append(
            "• Zonas: "
            + " · ".join([
                formatear_chip_zona("🪣", "Arenero", zonas["arenero"], dur_media["arenero"], dur_total["arenero"]),
                formatear_chip_zona("🍽️", "Comedero", zonas["comedero"], dur_media["comedero"], dur_total["comedero"]),
                formatear_chip_zona("💧", "Bebedero", zonas["bebedero"], dur_media["bebedero"], dur_total["bebedero"]),
                formatear_chip_zona("🛏️", "Cama", zonas["cama"], dur_media["cama"], dur_total["cama"], es_cama=True),
            ])
        )

    return "\n".join(lineas)


# --- 2. Cliente MQTT (EMQX Cloud -> InfluxDB + Alertas inmediatas) ---
mqtt_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
mqtt_client.username_pw_set(MQTT_USER, MQTT_PASS)
mqtt_client.tls_set(cert_reqs=ssl.CERT_REQUIRED)


def on_connect(client, userdata, flags, reason_code, properties):
    print("Conectado a EMQX Cloud con código:", reason_code)
    client.subscribe("miaura/#")


def on_message(client, userdata, msg):
    topic = msg.topic
    try:
        payload = json.loads(msg.payload.decode("utf-8"))
        partes = topic.split("/")
        if len(partes) < 3:
            return

        gw_id = partes[1]
        tipo = partes[2]

        # Estado del gateway (soporta miaura/GW_01/estado y miaura/GW_01/status)
        if tipo in ("estado", "status"):
            es_offline = (
                payload.get("estado") == "offline"
                or payload.get("online") is False
            )
            info_previa = estado_gateways.get(gw_id)
            estaba_offline = (info_previa is not None and not info_previa["online"])
            estado_gateways[gw_id] = {"online": not es_offline, "ultimo_ts": time.time()}

            # Si es mensaje retenido al iniciar/reconectar el backend, solo sincronizar estado sin repetir alerta
            if msg.retain:
                return

            chat_id = obtener_chat_id(gw_id)
            if es_offline:
                if chat_id:
                    prev_msg = mensajes_estado_gw.pop(gw_id, None)
                    if prev_msg:
                        borrar_mensaje_telegram(prev_msg[0], prev_msg[1])
                    msg_id = enviar_alerta_telegram(
                        chat_id,
                        f"⚠️ Tu gateway {gw_id} se ha desconectado. Revisa la energía o el Wi-Fi.",
                        clave_antispam=(gw_id, "offline"),
                    )
                    if msg_id:
                        mensajes_estado_gw[gw_id] = (chat_id, msg_id)
            else:
                ultimas_alertas.pop((gw_id, "offline"), None)
                prev_msg = mensajes_estado_gw.pop(gw_id, None)
                if prev_msg:
                    borrar_mensaje_telegram(prev_msg[0], prev_msg[1])
                if chat_id and (estaba_offline or prev_msg is not None):
                    msg_id = enviar_alerta_telegram(
                        chat_id,
                        f"✅ Tu gateway {gw_id} ya está conectado al Wi-Fi y en línea.",
                    )
                    if msg_id:
                        mensajes_estado_gw[gw_id] = (chat_id, msg_id)
            return

        # Cualquier paquete de collar o nodo confirma que el Gateway está vivo
        info_previa = estado_gateways.get(gw_id)
        if info_previa is not None and not info_previa["online"]:
            ultimas_alertas.pop((gw_id, "offline"), None)
            prev_msg = mensajes_estado_gw.pop(gw_id, None)
            if prev_msg:
                borrar_mensaje_telegram(prev_msg[0], prev_msg[1])
            chat_id = obtener_chat_id(gw_id)
            if chat_id:
                msg_id = enviar_alerta_telegram(
                    chat_id,
                    f"✅ Tu gateway {gw_id} ya está conectado al Wi-Fi y en línea.",
                )
                if msg_id:
                    mensajes_estado_gw[gw_id] = (chat_id, msg_id)
        estado_gateways[gw_id] = {"online": True, "ultimo_ts": time.time()}

        if len(partes) < 4:
            return
        disp_id = partes[3]

        if tipo == "collar":
            mascota = obtener_mascota_activa(disp_id)
            m_id = str(mascota["mascota_id"]) if mascota else "sin_asignar"

            punto = (
                Point("actividad_collar")
                .tag("gw_id", gw_id)
                .tag("tag_id", disp_id)
                .tag("mascota_id", m_id)
                .field("actividad_rms", float(payload.get("actividad_rms", 0.0)))
                .field("pico_g", float(payload.get("pico_g", 0.0)))
                .field("bateria_v", float(payload.get("bateria_v", 0.0)))
                .field("rssi", int(payload.get("rssi", 0)))
            )
            write_api.write(bucket=INFLUX_BUCKET, org=INFLUX_ORG, record=punto)

            bateria = float(payload.get("bateria_v", 4.2))
            if 0 < bateria < 3.4:
                chat_id = obtener_chat_id(gw_id)
                if chat_id:
                    nombre = mascota["nombre_gato"] if mascota else disp_id
                    enviar_alerta_telegram(
                        chat_id,
                        f"🔋 Batería baja en el collar de {nombre} ({disp_id}): {bateria:.2f} V ({porcentaje_bateria(bateria)}%).",
                        clave_antispam=(gw_id, f"bat_{disp_id}"),
                    )

        elif tipo == "nodo":
            tag_id = str(payload.get("tag_id", "desconocido"))
            tipo_zona = str(payload.get("tipo_zona", "general"))
            duracion_seg = int(payload.get("duracion_seg", 0))
            mascota = obtener_mascota_activa(tag_id)
            m_id = str(mascota["mascota_id"]) if mascota else "sin_asignar"

            punto = (
                Point("eventos_zona")
                .tag("gw_id", gw_id)
                .tag("nodo_id", disp_id)
                .tag("tipo_zona", tipo_zona)
                .tag("tag_id", tag_id)
                .tag("mascota_id", m_id)
                .field("duracion_seg", duracion_seg)
                .field("visita", int(payload.get("visita", 1)))
            )
            srr_val = payload.get("srr_rpm")
            if srr_val is not None and float(srr_val) > 0:
                punto = punto.field("srr_rpm", float(srr_val))
            write_api.write(bucket=INFLUX_BUCKET, org=INFLUX_ORG, record=punto)

            # Alerta clínica aguda inmediata: permanencia prolongada en arenero (> 180 s = posible estranguria/obstrucción)
            if tipo_zona == "arenero" and duracion_seg >= 180:
                chat_id = obtener_chat_id(gw_id)
                if chat_id:
                    nombre_g = mascota["nombre_gato"] if mascota else tag_id
                    enviar_alerta_telegram(
                        chat_id,
                        f"🚨 Alerta clínica aguda ({nombre_g}): permaneció {duracion_seg} s ({duracion_seg / 60:.1f} min) continuos en el arenero. "
                        f"Una permanencia mayor a 3 min puede indicar esfuerzo urinario u obstrucción (estranguria).",
                        clave_antispam=(gw_id, f"estranguria_{m_id}"),
                    )

    except Exception as e:
        print(f"Error procesando mensaje en {topic}:", e)


mqtt_client.on_connect = on_connect
mqtt_client.on_message = on_message


# --- 3. Hilo periódico: Alertas de salud y Resumen diario (8:00 PM) ---
def monitor_salud_y_resumen():
    while True:
        try:
            ahora_ec = datetime.now(TZ_EC)
            hoy_str = ahora_ec.strftime("%Y-%m-%d")

            gws = supabase.table("gateways_usuarios").select("gw_id, chat_id").not_.is_("chat_id", "null").execute()
            for gw in (gws.data or []):
                gw_id = gw["gw_id"]
                chat_id = gw["chat_id"]

                mascotas = (
                    supabase.table("mascotas_tags")
                    .select("mascota_id, nombre_gato, creado_en")
                    .eq("gw_id", gw_id)
                    .eq("estado", "activo")
                    .execute()
                ).data or []

                # 1) Reglas de salud (solo si pasaron los 7 días de calibración)
                for m in mascotas:
                    creado = datetime.fromisoformat(m["creado_en"].replace("Z", "+00:00"))
                    dias_activo = (datetime.now(timezone.utc) - creado).days
                    if dias_activo < DIAS_CALIBRACION:
                        continue

                    zonas, dur_media, _, _, _, _, srr_media = consultar_resumen_24h(gw_id, m["mascota_id"])
                    if zonas["arenero"] >= 7:
                        enviar_alerta_telegram(
                            chat_id,
                            f"🚨 Alerta urinaria ({m['nombre_gato']}): registró {zonas['arenero']} visitas al arenero en las últimas 24 h (rango sano: 2–5). Conviene observar posibles signos de cistitis o FLUTD.",
                            clave_antispam=(gw_id, f"arenero_alto_{m['mascota_id']}"),
                        )
                    if zonas["arenero"] >= 2 and dur_media["arenero"] >= 150:
                        enviar_alerta_telegram(
                            chat_id,
                            f"⚠️ Alerta de esfuerzo en arenero ({m['nombre_gato']}): tiempo promedio de {dur_media['arenero']:.0f} s por visita en las últimas 24 h (normal < 120 s).",
                            clave_antispam=(gw_id, f"arenero_lento_{m['mascota_id']}"),
                        )
                    if srr_media is not None and srr_media >= 35.0:
                        enviar_alerta_telegram(
                            chat_id,
                            f"🚨 Alerta respiratoria ({m['nombre_gato']}): frecuencia respiratoria en reposo promedio de {srr_media:.1f} rpm en las últimas 24 h (rango clínico normal < 30 rpm).",
                            clave_antispam=(gw_id, f"srr_alto_{m['mascota_id']}"),
                        )

                    # Alertas de ausencia 24 h (solo si el Gateway está online y esa estación ya tuvo uso en los últimos 7 días)
                    gw_vivo = estado_gateways.get(gw_id, {}).get("online", False)
                    if gw_vivo:
                        base_7d = consultar_linea_base_7d(gw_id, m["mascota_id"])
                        tot_7d = base_7d["visitas_7d_total"]
                        if tot_7d["arenero"] >= 3 and zonas["arenero"] == 0:
                            enviar_alerta_telegram(
                                chat_id,
                                f"🚨 Alerta de ausencia en arenero ({m['nombre_gato']}): lleva 24 h sin registrar visitas al arenero.",
                                clave_antispam=(gw_id, f"sin_arenero_{m['mascota_id']}"),
                            )
                        if tot_7d["comedero"] >= 3 and zonas["comedero"] == 0:
                            enviar_alerta_telegram(
                                chat_id,
                                f"⚠️ Alerta nutricional ({m['nombre_gato']}): lleva 24 h sin registrar visitas al comedero.",
                                clave_antispam=(gw_id, f"sin_comedero_{m['mascota_id']}"),
                            )
                        if tot_7d["bebedero"] >= 3 and zonas["bebedero"] == 0:
                            enviar_alerta_telegram(
                                chat_id,
                                f"⚠️ Alerta de hidratación ({m['nombre_gato']}): lleva 24 h sin registrar visitas al bebedero.",
                                clave_antispam=(gw_id, f"sin_bebedero_{m['mascota_id']}"),
                            )

                # 2) Resumen diario a las 20:00 hora Ecuador
                if ahora_ec.hour == 20 and resumen_enviado_dia.get(gw_id) != hoy_str:
                    texto = construir_reporte_estado(gw_id, titulo="🌙 *Resumen diario MiauRA*")
                    enviar_alerta_telegram(
                        chat_id,
                        texto,
                        parse_mode="Markdown",
                        reply_markup=MARKUP_RESUMEN_DIARIO,
                    )
                    resumen_enviado_dia[gw_id] = hoy_str

        except Exception as e:
            print("Error en monitor periódico:", e)

        time.sleep(1800)  # Revisa cada 30 minutos


# --- 4. Menú interactivo de Telegram (Botones) ---
def teclado_principal():
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("📊 Estado de Hoy", callback_data="menu_estado"),
            InlineKeyboardButton("📋 Mis Gatos", callback_data="menu_mis_gatos"),
        ],
        [
            InlineKeyboardButton("🐱 Registrar Gato", callback_data="menu_registrar"),
            InlineKeyboardButton("📡 Vincular Gateway", callback_data="menu_vincular"),
        ],
        [InlineKeyboardButton("🔄 Liberar / Reutilizar Collar", callback_data="menu_liberar")],
    ])


def teclado_estado():
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("📈 Gráfica 24 h", callback_data="menu_grafica"),
            InlineKeyboardButton("🩺 Contraste Clínico", callback_data="menu_contraste"),
        ],
        [
            InlineKeyboardButton("🔄 Actualizar", callback_data="menu_estado"),
            InlineKeyboardButton("⬅️ Menú", callback_data="volver_menu"),
        ],
    ])


def teclado_contraste():
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("📊 Estado 24 h", callback_data="menu_estado"),
            InlineKeyboardButton("📈 Gráfica 24 h", callback_data="menu_grafica"),
        ],
        [InlineKeyboardButton("⬅️ Volver al menú", callback_data="volver_menu")],
    ])


def teclado_volver():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("⬅️ Volver al menú", callback_data="volver_menu")]
    ])


def vincular_gateway_logica(chat_id: int, gw_id: str, pin: str):
    res = supabase.table("gateways_usuarios").select("*").eq("gw_id", gw_id).execute()
    if not res.data:
        return "❌ Ese Gateway no existe. Revisa la etiqueta de tu equipo."
    gw = res.data[0]
    if gw["chat_id"] is not None and gw["chat_id"] != chat_id:
        return "⛔ Este Gateway ya está vinculado a otra cuenta."
    if str(gw.get("pin_seguridad", "")) != pin:
        return "🔑 PIN incorrecto. Verifica el código impreso en tu caja."
    supabase.table("gateways_usuarios").update({"chat_id": chat_id}).eq("gw_id", gw_id).execute()
    return f"✅ ¡Listo! Gateway `{gw_id}` vinculado a tu cuenta."


async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    estado_usuario.pop(chat_id, None)

    # Activación directa por QR: https://t.me/TuBot?start=GW_01-4829
    if context.args and "-" in context.args[0]:
        gw_id, pin = context.args[0].split("-", 1)
        resp = vincular_gateway_logica(chat_id, gw_id.strip(), pin.strip())
        await update.message.reply_text(resp, parse_mode="Markdown", reply_markup=teclado_principal())
        return

    await update.message.reply_text(
        "🐾 *Monitor MiauRA*\nElige una opción del menú:",
        parse_mode="Markdown",
        reply_markup=teclado_principal(),
    )


async def cmd_estado(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    estado_usuario.pop(chat_id, None)
    gws = supabase.table("gateways_usuarios").select("gw_id").eq("chat_id", chat_id).execute()
    if not gws.data:
        await update.message.reply_text("Primero vincula un gateway:", reply_markup=teclado_principal())
        return
    texto = construir_reporte_estado(gws.data[0]["gw_id"])
    await update.message.reply_text(texto, parse_mode="Markdown", reply_markup=teclado_estado())


async def cmd_contraste(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    estado_usuario.pop(chat_id, None)
    gws = supabase.table("gateways_usuarios").select("gw_id").eq("chat_id", chat_id).execute()
    if not gws.data:
        await update.message.reply_text("Primero vincula un gateway:", reply_markup=teclado_principal())
        return
    texto = construir_contraste_clinico(gws.data[0]["gw_id"])
    await update.message.reply_text(texto, parse_mode="Markdown", reply_markup=teclado_contraste())


async def cmd_grafica(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    estado_usuario.pop(chat_id, None)
    gws = supabase.table("gateways_usuarios").select("gw_id").eq("chat_id", chat_id).execute()
    if not gws.data:
        await update.message.reply_text("Primero vincula un gateway:", reply_markup=teclado_principal())
        return
    try:
        img_buf, caption = generar_grafica_24h(gws.data[0]["gw_id"])
        await update.message.reply_photo(
            photo=img_buf,
            caption=caption,
            parse_mode="Markdown",
            reply_markup=teclado_estado(),
        )
    except Exception as e:
        print("Error generando gráfica 24h:", e)
        await update.message.reply_text("No se pudo generar la gráfica en este momento.", reply_markup=teclado_principal())


async def cmd_gatos(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    estado_usuario.pop(chat_id, None)
    gws = supabase.table("gateways_usuarios").select("gw_id").eq("chat_id", chat_id).execute()
    if not gws.data:
        await update.message.reply_text("No tienes gateways vinculados.", reply_markup=teclado_principal())
        return
    gw_ids = [g["gw_id"] for g in gws.data]
    mascotas = (
        supabase.table("mascotas_tags")
        .select("*")
        .in_("gw_id", gw_ids)
        .eq("estado", "activo")
        .execute()
    )
    lineas = ["📋 *Mis Gateways y Gatos*"]
    for gid in gw_ids:
        lineas.append(f"📡 `{gid}`: {texto_estado_gateway(gid)}")
    if mascotas.data:
        lineas.append("\n🐱 *Mascotas activas:*")
        for m in mascotas.data:
            creado = datetime.fromisoformat(m["creado_en"].replace("Z", "+00:00"))
            dias = (datetime.now(timezone.utc) - creado).days
            nota = f"(calibrando: día {dias + 1}/{DIAS_CALIBRACION})" if dias < DIAS_CALIBRACION else "(monitoreo activo)"
            lineas.append(f"• *{esc_md(m['nombre_gato'])}* — `{m['tag_id']}` {nota}")
    else:
        lineas.append("\nNo tienes mascotas registradas todavía.")
    await update.message.reply_text("\n".join(lineas), parse_mode="Markdown", reply_markup=teclado_principal())


async def configurar_comandos_bot(application):
    try:
        await application.bot.set_my_commands([
            BotCommand("menu", "🐾 Menú principal (registrar gato o gateway)"),
            BotCommand("estado", "📊 Estado de hoy (24 h)"),
            BotCommand("grafica", "📈 Gráfica visual de 24 h"),
            BotCommand("contraste", "🩺 Literatura vs. rutina de mi gato"),
            BotCommand("gatos", "📋 Mis gateways y gatos"),
        ])
    except Exception as e:
        print("Aviso configurando comandos de menú:", e)
async def manejar_botones(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    chat_id = query.message.chat_id
    data = query.data

    if data == "volver_menu":
        estado_usuario.pop(chat_id, None)
        await editar_o_enviar(query, "🐾 *Monitor MiauRA*\nElige una opción del menú:", reply_markup=teclado_principal())

    elif data == "menu_vincular":
        estado_usuario[chat_id] = {"accion": "vincular"}
        await editar_o_enviar(
            query,
            "📡 Envíame el ID y el PIN de tu gateway separados por espacio.\nEjemplo: `GW_01 4829`",
            reply_markup=teclado_volver(),
        )

    elif data == "menu_registrar":
        gws = supabase.table("gateways_usuarios").select("gw_id").eq("chat_id", chat_id).execute()
        if not gws.data:
            await editar_o_enviar(query, "Primero debes vincular un gateway.", reply_markup=teclado_principal())
            return
        gw_id = gws.data[0]["gw_id"]
        estado_usuario[chat_id] = {"accion": "registrar_gato", "gw_id": gw_id}
        await editar_o_enviar(
            query,
            f"🐱 Usando tu gateway `{gw_id}`, envíame el ID del collar y el nombre de tu gato.\nEjemplo: `TAG_01 Luna`",
            reply_markup=teclado_volver(),
        )

    elif data == "menu_mis_gatos":
        gws = supabase.table("gateways_usuarios").select("gw_id").eq("chat_id", chat_id).execute()
        if not gws.data:
            await editar_o_enviar(query, "No tienes gateways vinculados.", reply_markup=teclado_principal())
            return
        gw_ids = [g["gw_id"] for g in gws.data]
        mascotas = (
            supabase.table("mascotas_tags")
            .select("*")
            .in_("gw_id", gw_ids)
            .eq("estado", "activo")
            .execute()
        )
        lineas = ["📋 *Mis Gateways y Gatos*"]
        for gid in gw_ids:
            lineas.append(f"📡 `{gid}`: {texto_estado_gateway(gid)}")

        if mascotas.data:
            lineas.append("\n🐱 *Mascotas activas:*")
            for m in mascotas.data:
                creado = datetime.fromisoformat(m["creado_en"].replace("Z", "+00:00"))
                dias = (datetime.now(timezone.utc) - creado).days
                nota = f"(calibrando: día {dias + 1}/{DIAS_CALIBRACION})" if dias < DIAS_CALIBRACION else "(monitoreo activo)"
                lineas.append(f"• *{esc_md(m['nombre_gato'])}* — `{m['tag_id']}` {nota}")
        else:
            lineas.append("\nNo tienes mascotas registradas todavía.")
        await editar_o_enviar(query, "\n".join(lineas), reply_markup=teclado_volver())

    elif data == "menu_estado":
        gws = supabase.table("gateways_usuarios").select("gw_id").eq("chat_id", chat_id).execute()
        if not gws.data:
            await editar_o_enviar(query, "Primero vincula un gateway.", reply_markup=teclado_principal())
            return
        gw_id = gws.data[0]["gw_id"]
        texto = construir_reporte_estado(gw_id)
        await editar_o_enviar(query, texto, reply_markup=teclado_estado())

    elif data == "menu_contraste":
        gws = supabase.table("gateways_usuarios").select("gw_id").eq("chat_id", chat_id).execute()
        if not gws.data:
            await editar_o_enviar(query, "Primero vincula un gateway.", reply_markup=teclado_principal())
            return
        gw_id = gws.data[0]["gw_id"]
        texto = construir_contraste_clinico(gw_id)
        await editar_o_enviar(query, texto, reply_markup=teclado_contraste())

    elif data == "menu_grafica":
        gws = supabase.table("gateways_usuarios").select("gw_id").eq("chat_id", chat_id).execute()
        if not gws.data:
            await editar_o_enviar(query, "Primero vincula un gateway.", reply_markup=teclado_principal())
            return
        gw_id = gws.data[0]["gw_id"]
        try:
            img_buf, caption = generar_grafica_24h(gw_id)
            await query.message.reply_photo(
                photo=img_buf,
                caption=caption,
                parse_mode="Markdown",
                reply_markup=teclado_volver(),
            )
        except Exception as e:
            print("Error generando gráfica 24h:", e)
            await query.message.reply_text("No se pudo generar la gráfica en este momento.", reply_markup=teclado_volver())

    elif data == "menu_liberar":
        gws = supabase.table("gateways_usuarios").select("gw_id").eq("chat_id", chat_id).execute()
        if not gws.data:
            await editar_o_enviar(query, "No tienes gateways vinculados.", reply_markup=teclado_principal())
            return
        gw_ids = [g["gw_id"] for g in gws.data]
        mascotas = (
            supabase.table("mascotas_tags")
            .select("mascota_id, nombre_gato, tag_id")
            .in_("gw_id", gw_ids)
            .eq("estado", "activo")
            .execute()
        )
        if not mascotas.data:
            await editar_o_enviar(query, "No tienes collares activos para liberar.", reply_markup=teclado_volver())
            return
        botones = [
            [InlineKeyboardButton(f"Archivar a {m['nombre_gato']} ({m['tag_id']})", callback_data=f"confirmar_liberar:{m['mascota_id']}")]
            for m in mascotas.data
        ]
        botones.append([InlineKeyboardButton("❌ Cancelar", callback_data="volver_menu")])
        await editar_o_enviar(
            query,
            "🔄 Selecciona el collar que deseas liberar.\n"
            "El historial anterior quedará archivado y el collar quedará listo para una nueva mascota:",
            reply_markup=InlineKeyboardMarkup(botones),
        )

    elif data.startswith("confirmar_liberar:"):
        m_id = int(data.split(":")[1])
        botones = InlineKeyboardMarkup([
            [InlineKeyboardButton("✅ Sí, archivar y liberar", callback_data=f"ejecutar_liberar:{m_id}")],
            [InlineKeyboardButton("❌ Cancelar", callback_data="volver_menu")],
        ])
        await editar_o_enviar(query, "¿Confirmas que deseas archivar esta mascota y dejar su collar libre?", reply_markup=botones)

    elif data.startswith("ejecutar_liberar:"):
        m_id = int(data.split(":")[1])
        supabase.table("mascotas_tags").update({"estado": "archivado", "tag_id": None}).eq("mascota_id", m_id).execute()
        await editar_o_enviar(
            query,
            "🕊️ Registro archivado correctamente. El collar ya está libre para registrarse con una nueva mascota.",
            reply_markup=teclado_principal(),
        )


async def manejar_texto(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    if chat_id not in estado_usuario:
        await update.message.reply_text("Usa los botones del menú para navegar:", reply_markup=teclado_principal())
        return

    flujo = estado_usuario.pop(chat_id)
    texto = update.message.text.strip()
    partes = texto.split()

    if flujo["accion"] == "vincular":
        if len(partes) < 2:
            await update.message.reply_text(
                "Formato incorrecto. Envía ID y PIN, por ejemplo: `GW_01 4829`",
                parse_mode="Markdown",
                reply_markup=teclado_principal(),
            )
            return
        resp = vincular_gateway_logica(chat_id, partes[0], partes[1])
        await update.message.reply_text(resp, parse_mode="Markdown", reply_markup=teclado_principal())

    elif flujo["accion"] == "registrar_gato":
        if len(partes) < 2:
            await update.message.reply_text(
                "Formato incorrecto. Envía ID del collar y nombre, por ejemplo: `TAG_01 Luna`",
                parse_mode="Markdown",
                reply_markup=teclado_principal(),
            )
            return
        tag_id = partes[0]
        nombre = " ".join(partes[1:])
        gw_id = flujo["gw_id"]

        existente = obtener_mascota_activa(tag_id)
        if existente:
            await update.message.reply_text(
                f"⛔ El collar `{tag_id}` ya está en uso por {esc_md(existente['nombre_gato'])}. Libéralo primero si deseas reutilizarlo.",
                parse_mode="Markdown",
                reply_markup=teclado_principal(),
            )
            return

        supabase.table("mascotas_tags").insert(
            {"tag_id": tag_id, "nombre_gato": nombre, "gw_id": gw_id, "estado": "activo"}
        ).execute()
        await update.message.reply_text(
            f"🐱 ¡Listo! *{esc_md(nombre)}* quedó registrado con el collar `{tag_id}`.\n"
            f"Durante los primeros {DIAS_CALIBRACION} días MiauRA aprenderá su rutina base.",
            parse_mode="Markdown",
            reply_markup=teclado_principal(),
        )


# --- Arranque principal ---
def construir_aplicacion_telegram():
    app = ApplicationBuilder().token(TELEGRAM_TOKEN).post_init(configurar_comandos_bot).build()
    app.add_handler(CommandHandler(["start", "menu"], cmd_start))
    app.add_handler(CommandHandler("estado", cmd_estado))
    app.add_handler(CommandHandler("grafica", cmd_grafica))
    app.add_handler(CommandHandler("contraste", cmd_contraste))
    app.add_handler(CommandHandler("gatos", cmd_gatos))
    app.add_handler(CallbackQueryHandler(manejar_botones))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, manejar_texto))
    return app


async def ejecutar_modo_webhook():
    global tg_app, tg_loop
    app = construir_aplicacion_telegram()
    tg_app = app
    tg_loop = asyncio.get_running_loop()

    await app.initialize()
    await configurar_comandos_bot(app)
    await app.start()

    threading.Thread(target=start_http_server, daemon=True).start()
    threading.Thread(target=keepalive_render, daemon=True).start()

    webhook_url = RENDER_EXTERNAL_URL.rstrip("/") + WEBHOOK_PATH
    await app.bot.set_webhook(
        url=webhook_url,
        allowed_updates=["message", "callback_query"],
    )
    print(f"Bot de Telegram activo por Webhook en Render ({RENDER_EXTERNAL_URL})")
    await asyncio.Event().wait()


if __name__ == "__main__":
    print("Iniciando backend comercial de MiauRA...")
    threading.Thread(target=monitor_salud_y_resumen, daemon=True).start()

    mqtt_client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
    mqtt_client.loop_start()

    if RENDER_EXTERNAL_URL:
        asyncio.run(ejecutar_modo_webhook())
    else:
        threading.Thread(target=start_http_server, daemon=True).start()
        app = construir_aplicacion_telegram()
        print("Bot de Telegram iniciado en modo Polling local...")
        app.run_polling(drop_pending_updates=False)
