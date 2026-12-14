import json
import socket
import struct
from typing import Any, Dict, Tuple

# CONSTANTES DEL PROTOCOLO DE APLICACIÓN (C1)

# Tipos de mensajes obligatorios
MSG_EVENTO = "EVENTO"
MSG_ACK = "ACK"
MSG_NACK = "NACK"
MSG_ERROR = "ERROR"
MSG_LATIDO = "LATIDO"
MSG_SUSCRIBIR = "SUSCRIBIR"
MSG_ESTADO = "ESTADO"

# Tipos adicionales para el cliente de administración (C6)
MSG_ADMIN_REQ = "ADMIN_REQ"
MSG_ADMIN_RESP = "ADMIN_RESP"

# Motivos estandarizados de rechazo (NACK)
MOTIVO_ZONA_LLENA = "ZONA_LLENA"
MOTIVO_ZONA_BLOQUEADA = "ZONA_BLOQUEADA"
MOTIVO_SALIDA_SIN_ENTRADA = "SALIDA_SIN_ENTRADA"
MOTIVO_VEHICULO_YA_DENTRO = "VEHICULO_YA_DENTRO"
MOTIVO_ZONA_INVALIDA = "ZONA_INVALIDA"

# Formato de cabecera TCP: 4 bytes enteros sin signo en orden de red (Big-Endian)
HEADER_FORMAT = "!I"
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)  # 4 bytes

# FUNCIONES DE TRANSPORTE TCP (CON DELIMITACIÓN DE LONGITUD)

def _recibir_exacto(sock: socket.socket, num_bytes: int) -> bytes:
    """
    Lee exactamente 'num_bytes' desde un socket TCP.
    Garantiza que si el sistema operativo fragmenta el paquete, se siga
    leyendo hasta completar la longitud esperada.
    """
    buffer = bytearray()
    while len(buffer) < num_bytes:
        fragmento = sock.recv(num_bytes - len(buffer))
        if not fragmento:
            # recv() devuelve b'' cuando el extremo remoto cerró la conexión
            raise ConnectionError("La conexión TCP se cerró inesperadamente.")
        buffer.extend(fragmento)
    return bytes(buffer)


def enviar_tcp(sock: socket.socket, mensaje: Dict[str, Any]) -> None:
    """
    Serializa un diccionario a JSON UTF-8, le antepone una cabecera de 4 bytes
    con su longitud y lo envía completo por TCP.
    """
    cuerpo_bytes = json.dumps(mensaje, ensure_ascii=False).encode("utf-8")
    cabecera = struct.pack(HEADER_FORMAT, len(cuerpo_bytes))
    sock.sendall(cabecera + cuerpo_bytes)


def recibir_tcp(sock: socket.socket) -> Dict[str, Any]:
    """
    Lee los 4 bytes de cabecera TCP para saber el tamaño del mensaje,
    luego lee el cuerpo JSON completo y lo devuelve como diccionario.
    """
    cabecera = _recibir_exacto(sock, HEADER_SIZE)
    (longitud_cuerpo,) = struct.unpack(HEADER_FORMAT, cabecera)
    
    cuerpo_bytes = _recibir_exacto(sock, longitud_cuerpo)
    try:
        return json.loads(cuerpo_bytes.decode("utf-8"))
    except json.JSONDecodeError as exc:
        raise ValueError(f"JSON inválido recibido por TCP: {exc}") from exc

# FUNCIONES DE TRANSPORTE UDP (DATAGRAMAS DISCRETOS)

def enviar_udp(sock: socket.socket, mensaje: Dict[str, Any], destino: Tuple[str, int]) -> None:
    """
    Serializa un diccionario a JSON UTF-8 y lo envía como un único datagrama UDP
    hacia la tupla (ip, puerto). No requiere prefijo de longitud porque UDP
    conserva los límites de cada datagrama.
    """
    cuerpo_bytes = json.dumps(mensaje, ensure_ascii=False).encode("utf-8")
    sock.sendto(cuerpo_bytes, destino)


def recibir_udp(sock: socket.socket, buffer_size: int = 4096) -> Tuple[Dict[str, Any], Tuple[str, int]]:
    """
    Recibe un datagrama UDP completo, decodifica el JSON y retorna:
    (diccionario_mensaje, (ip_origen, puerto_origen))
    """
    cuerpo_bytes, direccion_origen = sock.recvfrom(buffer_size)
    try:
        mensaje = json.loads(cuerpo_bytes.decode("utf-8"))
        return mensaje, direccion_origen
    except json.JSONDecodeError as exc:
        raise ValueError(f"JSON inválido recibido por UDP desde {direccion_origen}: {exc}") from exc

# CONSTRUCTORES DE MENSAJES (HELPERS PARA MANTENER UNIFORMIDAD)

def crear_evento(garita: str, zona: str, mov: str, placa: str, ts: str) -> Dict[str, Any]:
    return {
        "tipo": MSG_EVENTO,
        "garita": garita,
        "zona": zona,
        "mov": mov,
        "placa": placa,
        "ts": ts,
    }


def crear_ack(zona: str, libres: int, detalle: str = "OK") -> Dict[str, Any]:
    return {
        "tipo": MSG_ACK,
        "zona": zona,
        "libres": libres,
        "detalle": detalle,
    }


def crear_nack(motivo: str, zona: str, libres: int) -> Dict[str, Any]:
    return {
        "tipo": MSG_NACK,
        "motivo": motivo,
        "zona": zona,
        "libres": libres,
    }


def crear_error(detalle: str) -> Dict[str, Any]:
    return {
        "tipo": MSG_ERROR,
        "detalle": detalle,
    }


def crear_latido(garita: str, zona: str) -> Dict[str, Any]:
    return {
        "tipo": MSG_LATIDO,
        "garita": garita,
        "zona": zona,
    }


def crear_suscribir() -> Dict[str, Any]:
    return {
        "tipo": MSG_SUSCRIBIR,
    }


def crear_estado(seq: int, zonas: Dict[str, Any], garitas: Dict[str, str]) -> Dict[str, Any]:
    return {
        "tipo": MSG_ESTADO,
        "seq": seq,
        "zonas": zonas,
        "garitas": garitas,
    }