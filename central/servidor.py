import argparse
import os
import random
import socket
import sys
import threading
import time
from typing import Any, Dict, List, Set, Tuple

# Permite importar 'comun.protocolo' sin importar desde qué carpeta se ejecute el script
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from comun.protocolo import (
    MOTIVO_SALIDA_SIN_ENTRADA,
    MOTIVO_VEHICULO_YA_DENTRO,
    MOTIVO_ZONA_BLOQUEADA,
    MOTIVO_ZONA_INVALIDA,
    MOTIVO_ZONA_LLENA,
    MSG_ADMIN_REQ,
    MSG_ADMIN_RESP,
    MSG_EVENTO,
    MSG_LATIDO,
    MSG_SUSCRIBIR,
    crear_ack,
    crear_error,
    crear_estado,
    crear_nack,
    enviar_tcp,
    enviar_udp,
    recibir_tcp,
    recibir_udp,
)


class ServidorParkUPS:
    def __init__(
        self,
        host: str,
        port_tcp_garitas: int,
        port_tcp_admin: int,
        port_udp: int,
        perdida: float = 0.0,
        timeout_garita: float = 6.0,
        cap_a: int = 10,
        cap_b: int = 15,
        cap_c: int = 8,
    ):
        self.host = host
        self.port_tcp_garitas = port_tcp_garitas
        self.port_tcp_admin = port_tcp_admin
        self.port_udp = port_udp
        self.perdida = perdida
        self.timeout_garita = timeout_garita

        # Cerrojo (Exclusión mutua) para proteger todo el estado compartido
        self.lock = threading.Lock()

        # Estado de las zonas (C2)
        self.zonas: Dict[str, Dict[str, Any]] = {
            "A": {"capacidad": cap_a, "ocupados": 0, "bloqueada": False},
            "B": {"capacidad": cap_b, "ocupados": 0, "bloqueada": False},
            "C": {"capacidad": cap_c, "ocupados": 0, "bloqueada": False},
        }

        # Registro de vehículos dentro del campus: {placa: zona}
        self.vehiculos_dentro: Dict[str, str] = {}

        # Historial de eventos aceptados en memoria
        self.historial: List[Dict[str, Any]] = []

        # Registro de latidos de garitas (C4): {id_garita: {"ultimo_latido": float, "estado": str, "zona": str}}
        self.garitas: Dict[str, Dict[str, Any]] = {}

        # Paneles suscritos por UDP (C5): conjunto de tuplas (ip, puerto)
        self.paneles_suscritos: Set[Tuple[str, int]] = set()
        self.seq_estado: int = 0

        # Socket UDP compartido para escuchar latidos/suscripciones y hacer push
        self.sock_udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock_udp.bind((self.host, self.port_udp))

        self.ejecutando = True

    # LÓGICA DE NOTIFICACIÓN PUSH POR UDP A PANELES (C5)

    def _construir_payload_estado(self) -> Dict[str, Any]:
        """Debe llamarse con self.lock adquirido."""
        self.seq_estado += 1
        resumen_zonas = {}
        for z, info in self.zonas.items():
            libres = max(0, info["capacidad"] - info["ocupados"])
            resumen_zonas[z] = {
                "libres": libres,
                "ocupados": info["ocupados"],
                "capacidad": info["capacidad"],
                "bloqueada": info["bloqueada"],
            }

        resumen_garitas = {
            gid: info["estado"] for gid, info in self.garitas.items()
        }
        return crear_estado(self.seq_estado, resumen_zonas, resumen_garitas)

    def _notificar_paneles_bloqueado(self, destino_unico: Tuple[str, int] = None) -> None:
        """
        Envía el mensaje ESTADO a los paneles suscritos aplicando la probabilidad
        de pérdida configurada (--perdida). Debe llamarse con self.lock adquirido.
        """
        if not self.paneles_suscritos and destino_unico is None:
            return

        mensaje_estado = self._construir_payload_estado()
        destinatarios = [destino_unico] if destino_unico else list(self.paneles_suscritos)

        for panel_addr in destinatarios:
            # Simulación experimental de pérdida de paquetes UDP (C5 / Prueba 7)
            if random.random() < self.perdida:
                print(f"[UDP-SIM] Paquete ESTADO seq={mensaje_estado['seq']} DESCARTADO hacia {panel_addr}")
                continue
            try:
                enviar_udp(self.sock_udp, mensaje_estado, panel_addr)
            except OSError as exc:
                print(f"[UDP-WARN] Error enviando ESTADO a {panel_addr}: {exc}")

    # PROCESAMIENTO DE EVENTOS DE GARITAS POR TCP (C2)

    def procesar_evento(self, msg: Dict[str, Any]) -> Dict[str, Any]:
        garita = msg.get("garita", "DESCONOCIDA")
        zona = str(msg.get("zona", "")).upper()
        mov = str(msg.get("mov", "")).upper()
        placa = str(msg.get("placa", "")).upper()
        ts = msg.get("ts", "")

        with self.lock:
            if zona not in self.zonas:
                return crear_nack(MOTIVO_ZONA_INVALIDA, zona, 0)

            info_zona = self.zonas[zona]
            libres_actuales = info_zona["capacidad"] - info_zona["ocupados"]

            if mov == "ENTRADA":
                if info_zona["bloqueada"]:
                    print(f"[TCP-GARITA] NACK {garita} | {placa} -> Zona {zona} BLOQUEADA")
                    return crear_nack(MOTIVO_ZONA_BLOQUEADA, zona, libres_actuales)

                if libres_actuales <= 0:
                    print(f"[TCP-GARITA] NACK {garita} | {placa} -> Zona {zona} LLENA")
                    return crear_nack(MOTIVO_ZONA_LLENA, zona, 0)

                if placa in self.vehiculos_dentro:
                    print(f"[TCP-GARITA] NACK {garita} | {placa} ya se encuentra dentro")
                    return crear_nack(MOTIVO_VEHICULO_YA_DENTRO, zona, libres_actuales)

                # Entrada válida
                info_zona["ocupados"] += 1
                self.vehiculos_dentro[placa] = zona
                libres_nuevos = info_zona["capacidad"] - info_zona["ocupados"]

                self.historial.append({
                    "ts": ts,
                    "garita": garita,
                    "zona": zona,
                    "mov": "ENTRADA",
                    "placa": placa,
                })
                print(f"[TCP-GARITA] ACK  {garita} | ENTRADA {placa} en Zona {zona} (Libres: {libres_nuevos})")
                self._notificar_paneles_bloqueado()
                return crear_ack(zona, libres_nuevos, "ENTRADA_REGISTRADA")

            elif mov == "SALIDA":
                # Nota: Una zona bloqueada rechaza entradas pero SÍ acepta salidas (C6)
                if placa not in self.vehiculos_dentro or self.vehiculos_dentro[placa] != zona:
                    print(f"[TCP-GARITA] NACK {garita} | SALIDA {placa} sin entrada previa en Zona {zona}")
                    return crear_nack(MOTIVO_SALIDA_SIN_ENTRADA, zona, libres_actuales)

                # Salida válida
                del self.vehiculos_dentro[placa]
                info_zona["ocupados"] = max(0, info_zona["ocupados"] - 1)
                libres_nuevos = info_zona["capacidad"] - info_zona["ocupados"]

                self.historial.append({
                    "ts": ts,
                    "garita": garita,
                    "zona": zona,
                    "mov": "SALIDA",
                    "placa": placa,
                })
                print(f"[TCP-GARITA] ACK  {garita} | SALIDA  {placa} en Zona {zona} (Libres: {libres_nuevos})")
                self._notificar_paneles_bloqueado()
                return crear_ack(zona, libres_nuevos, "SALIDA_REGISTRADA")

            else:
                return crear_error(f"Movimiento desconocido: {mov}")

    def manejar_cliente_garita(self, conn: socket.socket, addr: Tuple[str, int]) -> None:
        print(f"[TCP-GARITA] Nueva conexión desde {addr}")
        try:
            while self.ejecutando:
                mensaje = recibir_tcp(conn)
                if mensaje.get("tipo") == MSG_EVENTO:
                    respuesta = self.procesar_evento(mensaje)
                else:
                    respuesta = crear_error("Tipo de mensaje no soportado en puerto de garitas")
                enviar_tcp(conn, respuesta)
        except (ConnectionError, OSError):
            # RNF2 / Prueba 5: La caída abrupta de una garita no detiene al servidor
            print(f"[TCP-GARITA] Desconexión de garita en {addr}")
        except Exception as exc:
            print(f"[TCP-GARITA] Error inesperado con {addr}: {exc}")
        finally:
            conn.close()

    def bucle_tcp_garitas(self) -> None:
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind((self.host, self.port_tcp_garitas))
        srv.listen(20)
        print(f"[INICIO] Servidor TCP Garitas escuchando en {self.host}:{self.port_tcp_garitas}")

        while self.ejecutando:
            try:
                conn, addr = srv.accept()
                hilo = threading.Thread(
                    target=self.manejar_cliente_garita, args=(conn, addr), daemon=True
                )
                hilo.start()
            except OSError:
                break

    # PROCESAMIENTO DE COMANDOS DE ADMINISTRACIÓN POR TCP (C6)

    def procesar_comando_admin(self, msg: Dict[str, Any]) -> Dict[str, Any]:
        comando = str(msg.get("comando", "")).upper()
        zona = str(msg.get("zona", "")).upper()

        with self.lock:
            if comando == "CONSULTAR":
                if zona:
                    if zona not in self.zonas:
                        return {"tipo": MSG_ADMIN_RESP, "ok": False, "error": f"Zona '{zona}' no existe."}
                    info = self.zonas[zona]
                    datos = {
                        zona: {
                            "capacidad": info["capacidad"],
                            "ocupados": info["ocupados"],
                            "libres": info["capacidad"] - info["ocupados"],
                            "bloqueada": info["bloqueada"],
                        }
                    }
                else:
                    datos = {
                        z: {
                            "capacidad": i["capacidad"],
                            "ocupados": i["ocupados"],
                            "libres": i["capacidad"] - i["ocupados"],
                            "bloqueada": i["bloqueada"],
                        }
                        for z, i in self.zonas.items()
                    }
                return {"tipo": MSG_ADMIN_RESP, "ok": True, "datos": datos}

            elif comando == "CAPACIDAD":
                if zona not in self.zonas:
                    return {"tipo": MSG_ADMIN_RESP, "ok": False, "error": f"Zona '{zona}' no existe."}
                try:
                    nueva_cap = int(msg.get("valor", -1))
                except (ValueError, TypeError):
                    return {"tipo": MSG_ADMIN_RESP, "ok": False, "error": "Capacidad inválida."}

                ocupados = self.zonas[zona]["ocupados"]
                if nueva_cap < ocupados:
                    return {
                        "tipo": MSG_ADMIN_RESP,
                        "ok": False,
                        "error": f"No se puede reducir capacidad a {nueva_cap}; hay {ocupados} vehículos dentro.",
                    }
                self.zonas[zona]["capacidad"] = nueva_cap
                print(f"[ADMIN] Capacidad de Zona {zona} actualizada a {nueva_cap}")
                self._notificar_paneles_bloqueado()
                return {
                    "tipo": MSG_ADMIN_RESP,
                    "ok": True,
                    "mensaje": f"Capacidad de Zona {zona} ajustada a {nueva_cap}.",
                }

            elif comando in ("BLOQUEAR", "DESBLOQUEAR"):
                if zona not in self.zonas:
                    return {"tipo": MSG_ADMIN_RESP, "ok": False, "error": f"Zona '{zona}' no existe."}
                bloquear = comando == "BLOQUEAR"
                self.zonas[zona]["bloqueada"] = bloquear
                estado_txt = "BLOQUEADA" if bloquear else "DESBLOQUEADA"
                print(f"[ADMIN] Zona {zona} {estado_txt}")
                self._notificar_paneles_bloqueado()
                return {
                    "tipo": MSG_ADMIN_RESP,
                    "ok": True,
                    "mensaje": f"Zona {zona} ahora está {estado_txt}.",
                }

            elif comando == "HISTORIAL":
                try:
                    n = int(msg.get("valor", 10))
                except (ValueError, TypeError):
                    n = 10
                ultimos = self.historial[-n:] if n > 0 else []
                return {"tipo": MSG_ADMIN_RESP, "ok": True, "historial": ultimos, "total_registrados": len(self.historial)}

            else:
                return {"tipo": MSG_ADMIN_RESP, "ok": False, "error": f"Comando desconocido: {comando}"}

    def manejar_cliente_admin(self, conn: socket.socket, addr: Tuple[str, int]) -> None:
        print(f"[TCP-ADMIN] Sesión administrativa iniciada desde {addr}")
        try:
            while self.ejecutando:
                mensaje = recibir_tcp(conn)
                if mensaje.get("tipo") == MSG_ADMIN_REQ:
                    respuesta = self.procesar_comando_admin(mensaje)
                else:
                    respuesta = crear_error("Se esperaba mensaje ADMIN_REQ")
                enviar_tcp(conn, respuesta)
        except (ConnectionError, OSError):
            print(f"[TCP-ADMIN] Sesión administrativa cerrada {addr}")
        finally:
            conn.close()

    def bucle_tcp_admin(self) -> None:
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind((self.host, self.port_tcp_admin))
        srv.listen(5)
        print(f"[INICIO] Servidor TCP Admin escuchando en {self.host}:{self.port_tcp_admin}")

        while self.ejecutando:
            try:
                conn, addr = srv.accept()
                hilo = threading.Thread(
                    target=self.manejar_cliente_admin, args=(conn, addr), daemon=True
                )
                hilo.start()
            except OSError:
                break

    # RECEPTOR UDP (LATIDOS DE GARITAS Y SUSCRIPCIÓN DE PANELES) + MONITOR (C4)

    def bucle_udp(self) -> None:
        print(f"[INICIO] Servidor UDP escuchando en {self.host}:{self.port_udp}")
        while self.ejecutando:
            try:
                mensaje, addr = recibir_udp(self.sock_udp)
                tipo = mensaje.get("tipo")

                if tipo == MSG_LATIDO:
                    garita_id = mensaje.get("garita", "DESCONOCIDA")
                    zona = mensaje.get("zona", "?")
                    ahora = time.time()

                    with self.lock:
                        registro = self.garitas.get(garita_id)
                        cambio_estado = False
                        if registro is None:
                            print(f"[UDP-LATIDO] Nueva garita registrada: {garita_id} (Zona {zona}) -> ACTIVA")
                            cambio_estado = True
                        elif registro["estado"] == "INACTIVA":
                            print(f"[UDP-LATIDO] Garita recuperada: {garita_id} -> ACTIVA")
                            cambio_estado = True

                        self.garitas[garita_id] = {
                            "ultimo_latido": ahora,
                            "estado": "ACTIVA",
                            "zona": zona,
                        }
                        if cambio_estado:
                            self._notificar_paneles_bloqueado()

                elif tipo == MSG_SUSCRIBIR:
                    with self.lock:
                        es_nuevo = addr not in self.paneles_suscritos
                        self.paneles_suscritos.add(addr)
                        if es_nuevo:
                            print(f"[UDP-PANEL] Nuevo panel suscrito desde {addr} (Total: {len(self.paneles_suscritos)})")
                        # Envía estado inmediato al panel que acaba de suscribirse
                        self._notificar_paneles_bloqueado(destino_unico=addr)

            except ValueError as exc:
                print(f"[UDP-WARN] {exc}")
            except OSError:
                break

    def monitor_garitas_inactivas(self) -> None:
        """Verifica periódicamente si alguna garita dejó de enviar latidos (C4)."""
        while self.ejecutando:
            time.sleep(1.0)
            ahora = time.time()
            with self.lock:
                hubo_cambios = False
                for gid, info in self.garitas.items():
                    if info["estado"] == "ACTIVA" and (ahora - info["ultimo_latido"]) > self.timeout_garita:
                        info["estado"] = "INACTIVA"
                        hubo_cambios = True
                        print(f"[MONITOR-C4] ALERTA: Garita {gid} marcada como INACTIVA (> {self.timeout_garita}s sin latidos)")

                if hubo_cambios:
                    self._notificar_paneles_bloqueado()

    def iniciar(self) -> None:
        hilo_garitas = threading.Thread(target=self.bucle_tcp_garitas, daemon=True)
        hilo_admin = threading.Thread(target=self.bucle_tcp_admin, daemon=True)
        hilo_udp = threading.Thread(target=self.bucle_udp, daemon=True)
        hilo_monitor = threading.Thread(target=self.monitor_garitas_inactivas, daemon=True)

        hilo_garitas.start()
        hilo_admin.start()
        hilo_udp.start()
        hilo_monitor.start()

        print(f"[SISTEMA] ParkUPS Central activo | Pérdida UDP simulada: {self.perdida*100:.1f}% | Timeout garita: {self.timeout_garita}s")
        print("[SISTEMA] Presiona Ctrl+C para detener el servidor.\n")

        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            print("\n[SISTEMA] Deteniendo servidor ParkUPS...")
            self.ejecutando = False
            self.sock_udp.close()


def main():
    parser = argparse.ArgumentParser(description="Servidor Central ParkUPS (TCP + UDP)")
    parser.add_argument("--host", default="0.0.0.0", help="IP de escucha (default: 0.0.0.0)")
    parser.add_argument("--port-tcp-garitas", type=int, default=5001, help="Puerto TCP para garitas (default: 5001)")
    parser.add_argument("--port-tcp-admin", type=int, default=5002, help="Puerto TCP para administrador (default: 5002)")
    parser.add_argument("--port-udp", type=int, default=5003, help="Puerto UDP para latidos y paneles (default: 5003)")
    parser.add_argument("--perdida", type=float, default=0.0, help="Probabilidad de pérdida UDP entre 0 y 1 (default: 0.0)")
    parser.add_argument("--timeout-garita", type=float, default=6.0, help="Segundos sin latido para marcar garita INACTIVA (default: 6.0)")
    parser.add_argument("--cap-a", type=int, default=10, help="Capacidad inicial Zona A (default: 10)")
    parser.add_argument("--cap-b", type=int, default=15, help="Capacidad inicial Zona B (default: 15)")
    parser.add_argument("--cap-c", type=int, default=8, help="Capacidad inicial Zona C (default: 8)")

    args = parser.parse_args()

    if not (0.0 <= args.perdida <= 1.0):
        parser.error("El parámetro --perdida debe estar entre 0.0 y 1.0")

    servidor = ServidorParkUPS(
        host=args.host,
        port_tcp_garitas=args.port_tcp_garitas,
        port_tcp_admin=args.port_tcp_admin,
        port_udp=args.port_udp,
        perdida=args.perdida,
        timeout_garita=args.timeout_garita,
        cap_a=args.cap_a,
        cap_b=args.cap_b,
        cap_c=args.cap_c,
    )
    servidor.iniciar()


if __name__ == "__main__":
    main()