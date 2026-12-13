# Proyecto MiauRA — Contexto Técnico Maestro

Sistema IoT de monitoreo de salud y actividad felina compuesto por collares BLE, estaciones fijas ESP-NOW, un Gateway Wi-Fi/MQTT y un backend en Python con bot de Telegram.

## 1. Arquitectura General
- **Collar (`TAG_01`)**: Emite balizas BLE (broadcast) con actividad (`RMS`, `pico_g`) y batería.
- **Estaciones fijas (arenero, comedero, bebedero, cama)**: Escanean BLE para identificar qué gato está presente (`tag_id` + `RSSI`) y envían eventos al Gateway por **ESP-NOW**.
- **Gateway (`GW_01`)**: Escucha simultáneamente **ESP-NOW** (estaciones) y **BLE** (collares) y sube toda la telemetría por **MQTT sobre TLS (puerto 8883)** a EMQX Cloud.
- **Backend (`main.py` en Render)**: Suscrito a `miaura/#` en EMQX Cloud, guarda series de tiempo en **InfluxDB**, metadatos/usuarios en **Supabase** y gestiona consultas/alertas vía **Bot de Telegram**.

## 2. Hardware y Firmware por Dispositivo
- **1. MiauRA Gateway (`GW_01` — Bridge Central, Validado)**: ESP32-WROOM-32U + antena externa 2.4 GHz (`CPU 240MHz`, `DIO`, `40MHz`, `4MB`, `Huge APP (3MB No OTA/1MB SPIFFS)`, `PSRAM Disabled`), USB 5 V. Portal cautivo `MiauRA-Setup-GW01` (botón BOOT 5 s o fallo Wi-Fi 15 s), escáner pasivo `NimBLE` 2.x filtrando `0x4D52` con antirrebote de `5 s`, receptor ESP-NOW (`MensajeNodoMiauRA`) y cliente MQTT TLS (`he24078e.ala.us-east-1.emqxsl.com:8883`).
- **2. MiauRA Tag (`TAG_01` — Collar Móvil, Validado)**: ESP32-C3 SuperMini + **LIS3DSH** (I2C `0x1D`, `WHO_AM_I` = `0x3F`, `Wire.h`) + divisor resistivo `2× 100 kΩ` + LiPo 3.7 V (300–500 mAh) con TP4056. Pinout: `GPIO6` (SDA), `GPIO7` (SCL), `GPIO0` (ADC batería), `3.3V` a `VCC` y `CS`. Escala `±4g`, `25 Hz`, 50 muestras, baliza BLE `1.5 s` con Manufacturer ID `0x4D52`, Deep Sleep `15 s`. Struct `PayloadBleCollar` (14 bytes packed): `tag_id[8]`, `rms_centi`, `pico_centi`, `bat_mv`.
- **3. MiauRA Box (Arenero)**: ESP32-C3 SuperMini con **OLED 0.42" integrada** (`72×40`, SSD1306 I2C `0x3C`, `SDA = GPIO5`, `SCL = GPIO6`) + sensor láser **ToF `VL53L0X`** (I2C `0x29`), USB-C 5 V. Escáner BLE Observer + ESP-NOW: identifica al gato por RSSI y mide permanencia exacta al cruzar umbral ToF.
- **4. MiauRA Feed & Hydro (Comedero/Bebedero)**: ESP32-C3 SuperMini con **OLED 0.42" integrada** (`SDA = GPIO5`, `SCL = GPIO6`, `0x3C`) + **2× ToF `VL53L0X`** (I2C reasignado con pin `XSHUT`: `0x30` y `0x29`) + **Barrera IR `TCRT5000`**, USB-C 5 V. Escáner BLE Observer + ESP-NOW: registra frecuencia y duración de consumo de alimento (`comedero`) y agua (`bebedero`) por gato.
- **5. MiauRA Rest (Cama)**: ESP32-C3 SuperMini con **OLED 0.42" integrada** (`SDA = GPIO5`, `SCL = GPIO6`, `0x3C`) + **Radar mmWave `HLK-LD2410C`** (24 GHz, UART) + **Sensor PIR `HC-SR501`**, USB-C 5 V. Escáner BLE Observer + ESP-NOW: detecta presencia y estima Frecuencia Respiratoria en Reposo (`srr_rpm`, zona `cama`).
- **Tópicos MQTT**: `miaura/GW_01/estado`, `miaura/GW_01/collar/TAG_01`, `miaura/GW_01/nodo/<nodo_id>`.

## 3. Backend (`main.py` en Render)
- **Supabase**: `gateways_usuarios` y `mascotas_tags`.
- **InfluxDB**: measurements `actividad_collar` y `eventos_zona`.
- **Telegram**: Menú con edición de mensaje (`edit_message_text`), estado 24 h por gato (batería, RSSI, última lectura, RMS, pico máx y zonas), alertas de batería `< 3.4 V`, desconexión de Gateway y resumen diario 20:00 UTC-5.

## 4. Próximas Tareas
1. Firmware de estaciones fijas con escaneo BLE (`TAG_01` + RSSI) y búsqueda automática de canal Wi-Fi para ESP-NOW.
2. Conectar batería LiPo real al collar (`GPIO0`) y quitar el valor de prueba `3.95 V`.
3. Botón opcional de gráfica 24 h en Telegram (`matplotlib`).
4. Implementar **Isolation Forest** (`scikit-learn` + `numpy`) en `monitor_salud_y_resumen()` de `main.py` una vez terminados todos los dispositivos y completados los 7 días de calibración.
