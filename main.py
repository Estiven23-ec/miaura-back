import json
import os
import ssl
import threading
import time
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer

import httpx
import paho.mqtt.client as mqtt
from influxdb_client import InfluxDBClient, Point
from influxdb_client.client.write_api import SYNCHRONOUS
from supabase import create_client
from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.error import BadRequest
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


# --- 1. Servidor HTTP para Render ---
class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-type", "text/plain; charset=utf-8")
        self.end_headers()
        self.wfile.write(b"MiauRA backend activo")

    def log_message(self, format, *args):
        return


def start_http_server():
    port = int(os.environ.get("PORT", "10000"))
    server = HTTPServer(("0.0.0.0", port), HealthHandler)
    print(f"Servidor HTTP escuchando en el puerto {port}")
    server.serve_forever()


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


def enviar_alerta_telegram(chat_id: int, texto: str, clave_antispam=None, parse_mode=None):
    ahora = time.time()
    if clave_antispam:
        ultimo = ultimas_alertas.get(clave_antispam, 0)
        if ahora - ultimo < COOLDOWN_ALERTA_SEG:
            return None
        ultimas_alertas[clave_antispam] = ahora

    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    body = {"chat_id": chat_id, "text": texto}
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
    try:
        await query.edit_message_text(texto, parse_mode=parse_mode, reply_markup=reply_markup)
    except BadRequest as e:
        if "Message is not modified" in str(e):
            return
        await query.message.reply_text(texto, parse_mode=parse_mode, reply_markup=reply_markup)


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

    zonas = {"arenero": 0, "comedero": 0, "bebedero": 0, "cama": 0}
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

    return zonas, act_media, pico_max, ultimo, srr_media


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
            zonas, act_media, pico_max, ultimo, srr_media = consultar_resumen_24h(gw_id, m["mascota_id"])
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
                f"• Zonas: 🪣 Arenero `{zonas['arenero']}` · "
                f"🍽️ Comedero `{zonas['comedero']}` · "
                f"💧 Bebedero `{zonas['bebedero']}` · "
                f"🛏️ Cama `{zonas['cama']}`"
            )
    else:
        zonas, act_media, pico_max, ultimo, srr_media = consultar_resumen_24h(gw_id)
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
            f"• Zonas: 🪣 Arenero `{zonas['arenero']}` · "
            f"🍽️ Comedero `{zonas['comedero']}` · "
            f"💧 Bebedero `{zonas['bebedero']}` · "
            f"🛏️ Cama `{zonas['cama']}`"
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
                if chat_id and (estaba_offline or prev_msg is not None or info_previa is None):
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
            mascota = obtener_mascota_activa(tag_id)
            m_id = str(mascota["mascota_id"]) if mascota else "sin_asignar"

            punto = (
                Point("eventos_zona")
                .tag("gw_id", gw_id)
                .tag("nodo_id", disp_id)
                .tag("tipo_zona", tipo_zona)
                .tag("tag_id", tag_id)
                .tag("mascota_id", m_id)
                .field("duracion_seg", int(payload.get("duracion_seg", 0)))
                .field("visita", int(payload.get("visita", 1)))
            )
            srr_val = payload.get("srr_rpm")
            if srr_val is not None and float(srr_val) > 0:
                punto = punto.field("srr_rpm", float(srr_val))
            write_api.write(bucket=INFLUX_BUCKET, org=INFLUX_ORG, record=punto)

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

                    zonas, _, _, _, srr_media = consultar_resumen_24h(gw_id, m["mascota_id"])
                    if zonas["arenero"] >= 7:
                        enviar_alerta_telegram(
                            chat_id,
                            f"🚨 Alerta de salud ({m['nombre_gato']}): registró {zonas['arenero']} visitas al arenero en las últimas 24 h. Conviene observar si presenta molestias urinarias.",
                            clave_antispam=(gw_id, f"arenero_alto_{m['mascota_id']}"),
                        )
                    if srr_media is not None and srr_media >= 38.0:
                        enviar_alerta_telegram(
                            chat_id,
                            f"🚨 Alerta respiratoria ({m['nombre_gato']}): frecuencia respiratoria en reposo promedio de {srr_media:.1f} rpm en las últimas 24 h (rango normal < 30 rpm).",
                            clave_antispam=(gw_id, f"srr_alto_{m['mascota_id']}"),
                        )

                # 2) Resumen diario a las 20:00 hora Ecuador
                if ahora_ec.hour == 20 and resumen_enviado_dia.get(gw_id) != hoy_str:
                    texto = construir_reporte_estado(gw_id, titulo="🌙 *Resumen diario MiauRA*")
                    enviar_alerta_telegram(chat_id, texto, parse_mode="Markdown")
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
            InlineKeyboardButton("🔄 Actualizar", callback_data="menu_estado"),
            InlineKeyboardButton("⬅️ Menú", callback_data="volver_menu"),
        ]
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
if __name__ == "__main__":
    print("Iniciando backend comercial de MiauRA...")
    threading.Thread(target=start_http_server, daemon=True).start()
    threading.Thread(target=monitor_salud_y_resumen, daemon=True).start()

    mqtt_client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
    mqtt_client.loop_start()

    app = ApplicationBuilder().token(TELEGRAM_TOKEN).build()
    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CallbackQueryHandler(manejar_botones))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, manejar_texto))

    print("Bot de Telegram con botones iniciado...")
    app.run_polling()
