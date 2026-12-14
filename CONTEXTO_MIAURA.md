# Proyecto MiauRA — Contexto Técnico Maestro

Sistema IoT de monitoreo de salud y actividad felina compuesto por collares BLE, estaciones fijas ESP-NOW, un Gateway Wi-Fi/MQTT y un backend en Python con bot de Telegram.

## 1. Arquitectura General
- **Collar (`TAG_01`)**: Emite balizas BLE (broadcast) con actividad (`RMS`, `pico_g`) y batería.
- **Estaciones fijas (arenero, comedero, bebedero, cama)**: Escanean BLE para identificar qué gato está presente (`tag_id` + `RSSI`) y envían eventos al Gateway por **ESP-NOW**.
- **Gateway (`GW_01`)**: Escucha simultáneamente **ESP-NOW** (estaciones) y **BLE** (collares) y sube toda la telemetría por **MQTT sobre TLS (puerto 8883)** a EMQX Cloud.
- **Backend (`main.py` en Render)**: Suscrito a `miaura/#` en EMQX Cloud, guarda series de tiempo en **InfluxDB**, metadatos/usuarios en **Supabase** y gestiona consultas/alertas vía **Bot de Telegram**.

## 2. Hardware y Firmware por Dispositivo
- **1. MiauRA Gateway (`GW_01` — `firmware/GATEWAY/GATEWAY.ino`)**: ESP32-WROOM-32U + antena externa 2.4 GHz (`CPU 240MHz`, `DIO`, `40MHz`, `4MB`, `Huge APP (3MB No OTA/1MB SPIFFS)`), USB 5 V. Portal cautivo `MiauRA-Setup-GW01`, escáner pasivo `NimBLE` 2.x (`0x4D52`), receptor ESP-NOW (`MensajeNodoMiauRA` + autodescubrimiento `MIAURA?` → `MIAURA!`) y cliente MQTT TLS (`he24078e.ala.us-east-1.emqxsl.com:8883`).
- **2. MiauRA Tag (`TAG_01` — `firmware/TAG/TAG.ino`)**: ESP32-C3 SuperMini + **MPU-6050 (GY-521)** (I2C `0x68`, lectura directa con `Wire.h`, giroscopio desactivado `PWR_MGMT_2 = 0x07` y modo Sleep `PWR_MGMT_1 = 0x40` antes de Deep Sleep) + divisor resistivo `2× 100 kΩ` + LiPo 3.7 V con TP4056. Pinout: `GPIO6` (SDA), `GPIO7` (SCL), `GPIO0` (ADC batería). Escala `±4g` (`8192 LSB/g`), `25 Hz`, 50 muestras, baliza BLE `1.5 s` (`0x4D52`), Deep Sleep `15 s`.
- **3. MiauRA Box (`Arenero` — `firmware/NODO_ARENERO/NODO_ARENERO.ino`)**: ESP32-C3 SuperMini con **OLED 0.42"** (`72×40`, `U8g2`, `SDA=GPIO5`, `SCL=GPIO6`, `0x3C`) + ToF **`VL53L0X`** (`0x29`), USB-C 5 V. Escáner BLE Observer + autodescubrimiento ESP-NOW + medición de permanencia en arenero.
- **4. MiauRA Feed & Hydro (`Comedero/Bebedero` — `firmware/NODO_FEED_HYDRO/NODO_FEED_HYDRO.ino`)**: ESP32-C3 SuperMini con **OLED 0.42"** (`SDA=GPIO5`, `SCL=GPIO6`, `0x3C`) + **2× `VL53L0X`** (`XSHUT` comedero `GPIO3` → `0x30`, `XSHUT` bebedero `GPIO4` → `0x29`) + barrera IR **`TCRT5000`** (`DO=GPIO1` a `3.3V`), USB-C 5 V.
- **5. MiauRA Rest (`Cama` — `firmware/NODO_CAMA/NODO_CAMA.ino`)**: ESP32-C3 SuperMini con **OLED 0.42"** (`SDA=GPIO5`, `SCL=GPIO6`, `0x3C`) + radar 24 GHz **`HLK-LD2410C`** (`UART1 256000 bps`, `RX=GPIO20`, `TX=GPIO21`, `5V`) + PIR **`HC-SR501`** (`OUT=GPIO3`, `5V`), con estimación de respiración en reposo (`srr_rpm`).
- **Tópicos MQTT**: `miaura/GW_01/estado`, `miaura/GW_01/collar/TAG_01`, `miaura/GW_01/nodo/<nodo_id>`.

## 3. Backend (`main.py` en Render)
- **Supabase**: `gateways_usuarios` y `mascotas_tags`.
- **InfluxDB**: measurements `actividad_collar` y `eventos_zona` (`visita`, `duracion_seg`, `srr_rpm`).
- **Telegram**: Menú con edición de mensaje (`edit_message_text`), estado 24 h por gato (batería, RSSI, última lectura, RMS, pico máx, `SRR` y las 4 zonas: arenero, comedero, bebedero, cama), borrado automático de aviso de desconexión al reconectar el Gateway, alertas de batería `< 3.4 V`, frecuencia urinaria `>= 7`, `SRR >= 38 rpm` y resumen diario 20:00 UTC-5.

## 4. Próximas Tareas
1. Flashear `GATEWAY.ino` actualizado y probar en hardware las 3 estaciones fijas (`NODO_ARENERO`, `NODO_FEED_HYDRO`, `NODO_CAMA`).
2. Conectar batería LiPo real al collar (`GPIO0`) y quitar el valor de prueba `3.95 V`.
3. Botón opcional de gráfica 24 h en Telegram (`matplotlib`).
4. Implementar **Isolation Forest** (`scikit-learn` + `numpy`) en `monitor_salud_y_resumen()` de `main.py` una vez terminados todos los dispositivos y completados los 7 días de calibración.
