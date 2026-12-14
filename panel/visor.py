import argparse
import os
import socket
import sys
import time
from typing import Any, Dict

# Permite importar 'comun.protocolo' desde la raíz del proyecto
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from comun.protocolo import (
    MSG_ESTADO,
    crear_suscribir,
    enviar_udp,
    recibir_udp,
)


class PanelOcupacion:
    def __init__(self, host: str, port_udp: int, nombre_panel: str = "PANEL-1"):
        self.host = host
        self.port_udp = port_udp
        self.nombre_panel = nombre_panel
        self.destino_central = (self.host, self.port_udp)

        # Socket UDP cliente
        self.sock_udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        # Timeout de 3 segundos para poder re-suscribir si no llegan datos iniciales
        self.sock_udp.settimeout(3.0)

        # Control de secuencia y métricas de red UDP (C5)
        self.ultimo_seq: int = 0
        self.mensajes_recibidos: int = 0
        self.mensajes_perdidos: int = 0
        self.mensajes_desordenados: int = 0

    @staticmethod
    def limpiar_pantalla() -> None:
        os.system("cls" if os.name == "nt" else "clear")

    def suscribirse(self) -> None:
        enviar_udp(self.sock_udp, crear_suscribir(), self.destino_central)

    def renderizar(self, zonas: Dict[str, Any], garitas: Dict[str, str]) -> None:
        self.limpiar_pantalla()
        print("=" * 64)
        print(f"   PARK-UPS | PANEL DE OCUPACIÓN EN TIEMPO REAL ({self.nombre_panel})")
        print(f"   Servidor: {self.host}:{self.port_udp} | Última seq: {self.ultimo_seq}")
        print("=" * 64)

        # Tabla de Zonas
        print(f"\n{'ZONA':<8} {'LIBRES':<10} {'OCUPADOS':<10} {'CAPACIDAD':<11} {'ESTADO'}")
        print("-" * 64)
        for zona_id in sorted(zonas.keys()):
            info = zonas[zona_id]
            libres = info.get("libres", 0)
            ocupados = info.get("ocupados", 0)
            capacidad = info.get("capacidad", 0)
            bloqueada = info.get("bloqueada", False)

            if bloqueada:
                estado_str = "[BLOQUEADA]"
            elif libres == 0:
                estado_str = "[LLENA]"
            else:
                estado_str = "DISPONIBLE"

            print(f"Zona {zona_id:<3} {libres:<10} {ocupados:<10} {capacidad:<11} {estado_str}")

        # Estado de Garitas (C4)
        print("\n" + "-" * 64)
        print("ESTADO DE GARITAS:")
        if not garitas:
            print("  (Sin garitas reportando aún)")
        else:
            for gid in sorted(garitas.keys()):
                est = garitas[gid]
                marca = "ACTIVA" if est == "ACTIVA" else "INACTIVA (!)"
                print(f"  * {gid:<10} -> {marca}")

        # Métricas de confiabilidad UDP (C5 / Prueba 7)
        print("\n" + "-" * 64)
        print("MÉTRICAS DE TRANSPORTE UDP:")
        print(
            f"  Recibidos válidos: {self.mensajes_recibidos} | "
            f"Perdidos detectados: {self.mensajes_perdidos} | "
            f"Atrasados descartados: {self.mensajes_desordenados}"
        )
        print("=" * 64)
        print("Presiona Ctrl+C para cerrar el panel.")

    def iniciar(self) -> None:
        print(f"[{self.nombre_panel}] Suscribiéndose al central en {self.host}:{self.port_udp}...")
        self.suscribirse()

        try:
            while True:
                try:
                    mensaje, _ = recibir_udp(self.sock_udp)
                    if mensaje.get("tipo") != MSG_ESTADO:
                        continue

                    seq = int(mensaje.get("seq", 0))

                    # 1. Detección de mensajes duplicados o desordenados/atrasados (C5)
                    if seq <= self.ultimo_seq:
                        self.mensajes_desordenados += 1
                        # Se descarta el paquete atrasado sin refrescar con datos viejos
                        continue

                    # 2. Detección de paquetes perdidos por salto de secuencia
                    if self.ultimo_seq > 0 and seq > self.ultimo_seq + 1:
                        perdidos_ahora = seq - self.ultimo_seq - 1
                        self.mensajes_perdidos += perdidos_ahora

                    # 3. Actualización válida
                    self.ultimo_seq = seq
                    self.mensajes_recibidos += 1

                    zonas = mensaje.get("zonas", {})
                    garitas = mensaje.get("garitas", {})
                    self.renderizar(zonas, garitas)

                except socket.timeout:
                    # Si aún no ha recibido el primer estado, reenvía SUSCRIBIR
                    if self.ultimo_seq == 0:
                        print(f"[{self.nombre_panel}] Esperando respuesta del central, reintentando suscripción...")
                        self.suscribirse()
                except ValueError as exc:
                    print(f"[{self.nombre_panel}] Error de formato: {exc}")

        except KeyboardInterrupt:
            print(f"\n[{self.nombre_panel}] Cerrado por el usuario.")
            print(
                f"Resumen final -> Válidos: {self.mensajes_recibidos}, "
                f"Perdidos: {self.mensajes_perdidos}, Desordenados: {self.mensajes_desordenados}"
            )
        finally:
            self.sock_udp.close()


def main():
    parser = argparse.ArgumentParser(description="Panel de Ocupación ParkUPS (Cliente UDP)")
    parser.add_argument("--host", required=True, help="IP del servidor central")
    parser.add_argument("--port-udp", type=int, default=5003, help="Puerto UDP del central (default: 5003)")
    parser.add_argument("--nombre", default="PANEL-1", help="Nombre identificador del panel (default: PANEL-1)")

    args = parser.parse_args()
    panel = PanelOcupacion(host=args.host, port_udp=args.port_udp, nombre_panel=args.nombre)
    panel.iniciar()


if __name__ == "__main__":
    main()