# ParkUPS · Entregable 2: Comunicación entre procesos con sockets TCP y UDP

Sistema distribuido (prototipo) para el control de ocupación de las zonas de parqueo de la UPS sede Guayaquil.
Asignatura: Sistemas Distribuidos (E-CT-ICO-160) · Universidad Politécnica Salesiana · 2026–2027.

**Integrantes:**
- Yannik Borbor Orellana
- Melanie Ortega Aranda

## Requisitos

- Python 3.10 o superior.
- Solo biblioteca estándar (`socket`, `threading`, `json`, `struct`, `argparse`, `time`, `random`). No hay que instalar nada con `pip`.

## Protocolos de transporte usados

- Garita → Central (eventos): TCP, puerto 5001.
- Administrador → Central (operaciones): TCP, puerto 5002.
- Garita → Central (latido): UDP, puerto 5003.
- Panel → Central (suscripción): UDP, puerto 5003.
- Central → Panel (estado, push): UDP, desde el puerto 5003.

Todos los mensajes son JSON. En TCP cada mensaje lleva un prefijo de 4 bytes (big-endian, `struct '!I'`) con su longitud. En UDP cada datagrama es un mensaje y no necesita delimitación.

Tipos de mensaje: `EVENTO`, `ACK`, `NACK`, `ERROR`, `LATIDO`, `SUSCRIBIR`, `ESTADO`, `ADMIN_REQ`, `ADMIN_RESP`.

## Cómo ejecutar

Ejecutar **siempre desde la carpeta raíz `parkups/`**. En Windows se puede usar `py` en lugar de `python`; en Linux, `python3`.

Ninguna dirección IP ni puerto está fijo en el código: todo se pasa por línea de comandos. En los ejemplos, `<IP_CENTRAL>` es la IP del equipo donde corre el servidor central (por ejemplo `192.168.100.224`). Si todo corre en el mismo equipo se puede usar `127.0.0.1`.

### 1. Servidor central

```bash
python central/servidor.py --host 0.0.0.0 \
    --port-tcp-garitas 5001 --port-tcp-admin 5002 --port-udp 5003
```

Parámetros:
- `--host`: IP de escucha (por defecto `0.0.0.0`).
- `--port-tcp-garitas`: puerto TCP para garitas (por defecto `5001`).
- `--port-tcp-admin`: puerto TCP para administración (por defecto `5002`).
- `--port-udp`: puerto UDP para latidos y paneles (por defecto `5003`).
- `--perdida`: probabilidad (0 a 1) de descartar mensajes UDP `ESTADO` (por defecto `0.0`).
- `--timeout-garita`: segundos sin latido para marcar una garita INACTIVA (por defecto `6.0`).
- `--cap-a`, `--cap-b`, `--cap-c`: capacidad inicial de cada zona (por defecto `10`, `15` y `8`).

Ejemplo con capacidades pequeñas y 10 % de pérdida simulada:

```bash
python central/servidor.py --host 0.0.0.0 --cap-a 5 --cap-b 5 --cap-c 5 --perdida 0.1
```

### 2. Simulador de garita (una terminal por garita)

```bash
python garita/simulador.py --host <IP_CENTRAL> --port-tcp 5001 --port-udp 5003 \
    --garita G-A1 --zona A --tasa 20
```

Parámetros:
- `--host`: IP del servidor central (obligatorio).
- `--port-tcp`: puerto TCP de garitas (por defecto `5001`).
- `--port-udp`: puerto UDP del central (por defecto `5003`).
- `--garita`: identificador único, por ejemplo `G-A1` (obligatorio).
- `--zona`: zona `A`, `B` o `C` (obligatorio).
- `--tasa`: eventos por minuto (por defecto `12.0`).
- `--intervalo-latido`: segundos entre latidos UDP (por defecto `2.0`).

Si el servidor no está disponible, la garita reintenta la conexión TCP con espera creciente (1, 2, 4, 8 y hasta 16 s) mientras sigue enviando latidos UDP.

Ejemplo con tres garitas (en tres terminales):

```bash
python garita/simulador.py --host <IP_CENTRAL> --garita G-A1 --zona A --tasa 20
python garita/simulador.py --host <IP_CENTRAL> --garita G-B1 --zona B --tasa 20
python garita/simulador.py --host <IP_CENTRAL> --garita G-B2 --zona B --tasa 20
```

### 3. Panel de ocupación (una terminal por panel)

```bash
python panel/visor.py --host <IP_CENTRAL> --port-udp 5003 --nombre PANEL-1
```

Parámetros:
- `--host`: IP del servidor central (obligatorio).
- `--port-udp`: puerto UDP del central (por defecto `5003`).
- `--nombre`: nombre del panel (por defecto `PANEL-1`).

El panel se suscribe por UDP y se actualiza con cada cambio. Muestra libres, ocupados y estado de cada zona, el estado de las garitas (ACTIVA/INACTIVA) y las métricas de secuencia: mensajes recibidos, perdidos y atrasados descartados.

### 4. Cliente de administración

```bash
python admin/consola_admin.py --host <IP_CENTRAL> --port-tcp 5002
```

Comandos disponibles dentro de la consola:
- `CONSULTAR [zona]`: capacidad, ocupados y libres de una zona (o de todas).
- `CAPACIDAD zona n`: cambia la capacidad; no puede quedar por debajo de los ocupados.
- `BLOQUEAR zona`: la zona rechaza entradas pero acepta salidas.
- `DESBLOQUEAR zona`: vuelve a aceptar entradas.
- `HISTORIAL n`: últimos `n` eventos registrados.
- `AYUDA` y `SALIR`: mostrar la ayuda y cerrar la consola.

## Ejecución distribuida (dos equipos o VM)

1. En el equipo A (central): `python central/servidor.py --host 0.0.0.0` y la consola de administración.
2. En el equipo B (VM u otro PC): garitas y paneles con `--host <IP_DEL_EQUIPO_A>`.
3. Verificar conectividad antes de iniciar (`ping`, `nc -zv <IP_CENTRAL> 5001`).
4. Permitir en el firewall del equipo A los puertos **TCP 5001, 5002** y **UDP 5003**.
5. Si se usa una VM de VirtualBox, configurar su red en modo *Adaptador puente* (o *Solo anfitrión* y usar la IP de ese adaptador).
6. Dentro de una VM, `127.0.0.1` es la propia VM: usar siempre la IP real del equipo central.

## Captura de tráfico (Wireshark / tcpdump)

Para capturar en la VM Ubuntu y analizar después en Wireshark:

```bash
sudo tcpdump -i any -w ~/parkups_captura.pcap 'tcp port 5001 or udp port 5003'
```

Filtro de visualización en Wireshark: `tcp.port == 5001 or udp.port == 5003`.

## Pruebas realizadas

1. Ejecución distribuida en dos equipos (Windows + VM Ubuntu), sin IP fija en el código.
2. Tres garitas concurrentes sobre dos o más zonas y dos paneles suscritos.
3. Llenado de una zona hasta recibir `NACK` (`ZONA_LLENA`).
4. Bloqueo de zona y ajuste de capacidad desde el cliente de administración.
5. Cierre abrupto de una garita: pasa a INACTIVA en el panel y se recupera al reiniciarla.
6. Caída del servidor central: reintentos TCP con espera creciente vs. latidos UDP que siguen enviándose.
7. Pérdida simulada con `--perdida` 0, 0.1 y 0.3: mensajes `ESTADO` perdidos detectados por el panel; los eventos TCP no se pierden.
8. Captura con Wireshark de TCP (handshake, datos y cierre) y de datagramas UDP de latido y estado.
