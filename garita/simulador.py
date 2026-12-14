import argparse
import datetime
import os
import random
import socket
import string
import sys
import threading
import time
from typing import List, Optional

# Permite importar 'comun.protocolo' desde la raíz del proyecto
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from comun.protocolo import (
    MSG_ACK,
    MSG_NACK,
    crear_evento,
    crear_latido,
    enviar_tcp,
    enviar_udp,
    recibir_tcp,
)


class SimuladorGarita:
    def __init__(
        self,
        host: str,
        port_tcp: int,
        port_udp: int,
        garita_id: str,
        zona: str,
        tasa: float,
        intervalo_latido: float = 2.0,
    ):
        self.host = host
        self.port_tcp = port_tcp
        self.port_udp = port_udp
        self.garita_id = garita_id
        self.zona = zona.upper()
        self.tasa = tasa
        self.intervalo_latido = intervalo_latido

        # Lista local de placas dentro de esta zona (para salidas coherentes)
        self.vehiculos_dentro: List[str] = []

        # Socket TCP persistente hacia el servidor central
        self.sock_tcp: Optional[socket.socket] = None

        # Socket UDP sin conexión para latidos periódicos
        self.sock_udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)

        self.ejecutando = True

    # GENERACIÓN DE PLACAS ECUATORIANAS Y EVENTOS COHERENTES (C3)

    @staticmethod
    def generar_placa_ecuador() -> str:
        """
        Genera una placa aleatoria con formato ecuatoriano: 3 letras + guion + 4 dígitos.
        La primera letra corresponde a una provincia real (ej. G: Guayas, P: Pichincha, A: Azuay).
        """
        provincias = ["G", "P", "A", "M", "E", "L", "O", "R", "S", "T"]
        primera = random.choice(provincias)
        otras_dos = "".join(random.choices(string.ascii_uppercase, k=2))
        numeros = "".join(random.choices(string.digits, k=4))
        return f"{primera}{otras_dos}-{numeros}"

    def _decidir_movimiento(self) -> tuple[str, str]:
        """
        Alterna entradas y salidas de manera coherente:
        Solo puede salir un vehículo que previamente haya entrado por esta garita.
        """
        if not self.vehiculos_dentro:
            # Si no hay vehículos registrados localmente, obligatoriamente es ENTRADA
            return "ENTRADA", self.generar_placa_ecuador()

        # Si hay vehículos dentro, 60% probabilidad de ENTRADA y 40% de SALIDA
        if random.random() < 0.6:
            placa = self.generar_placa_ecuador()
            while placa in self.vehiculos_dentro:
                placa = self.generar_placa_ecuador()
            return "ENTRADA", placa
        else:
            placa = random.choice(self.vehiculos_dentro)
            return "SALIDA", placa

    # HILO DE LATIDOS PERIÓDICOS POR UDP (C3 / C4)

    def bucle_latidos_udp(self) -> None:
        """
        Envía un datagrama LATIDO por UDP cada 'intervalo_latido' segundos.
        No depende del estado de la conexión TCP: si el central cae, sigue enviando
        sin detenerse ni lanzar errores fatales (Prueba 6).
        """
        destino = (self.host, self.port_udp)
        mensaje_latido = crear_latido(self.garita_id, self.zona)

        while self.ejecutando:
            try:
                enviar_udp(self.sock_udp, mensaje_latido, destino)
            except OSError as exc:
                print(f"[UDP-LATIDO] Aviso de red al enviar latido: {exc}")
            time.sleep(self.intervalo_latido)

    # CONEXIÓN Y REINTENTOS TCP CON ESPERA CRECIENTE (C3 / Prueba 6)

    def conectar_tcp_con_reintentos(self) -> bool:
        """
        Intenta conectar por TCP al servidor central. Si falla, realiza reintentos
        con espera creciente (backoff exponencial: 1s, 2s, 4s, 8s...).
        """
        intento = 0
        espera = 1.0
        max_espera = 16.0

        while self.ejecutando:
            intento += 1
            try:
                nuevo_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                nuevo_sock.settimeout(5.0)
                nuevo_sock.connect((self.host, self.port_tcp))
                nuevo_sock.settimeout(None)
                self.sock_tcp = nuevo_sock
                print(f"[TCP-{self.garita_id}] Conectado exitosamente al central ({self.host}:{self.port_tcp})")
                return True
            except OSError as exc:
                print(
                    f"[TCP-{self.garita_id}] Servidor no disponible (intento #{intento}: {exc}). "
                    f"Reintentando en {espera:.1f}s..."
                )
                time.sleep(espera)
                espera = min(max_espera, espera * 2)

        return False

    def _cerrar_tcp(self) -> None:
        if self.sock_tcp:
            try:
                self.sock_tcp.close()
            except OSError:
                pass
            self.sock_tcp = None

    # BUCLE PRINCIPAL DE GENERACIÓN DE EVENTOS

    def iniciar(self) -> None:
        print(
            f"[INICIO] Garita {self.garita_id} | Zona: {self.zona} | "
            f"Tasa: {self.tasa} eventos/min | Latido UDP: {self.intervalo_latido}s"
        )

        # Arrancar el hilo independiente de latidos UDP
        hilo_udp = threading.Thread(target=self.bucle_latidos_udp, daemon=True)
        hilo_udp.start()

        # Intervalo en segundos entre cada evento según la tasa (eventos por minuto)
        intervalo_eventos = 60.0 / self.tasa if self.tasa > 0 else 5.0

        try:
            while self.ejecutando:
                # Asegurar que exista una conexión TCP activa
                if self.sock_tcp is None:
                    if not self.conectar_tcp_con_reintentos():
                        break

                mov, placa = self._decidir_movimiento()
                ts = datetime.datetime.now().isoformat(timespec="seconds")
                evento = crear_evento(self.garita_id, self.zona, mov, placa, ts)

                try:
                    enviar_tcp(self.sock_tcp, evento)
                    respuesta = recibir_tcp(self.sock_tcp)

                    tipo_resp = respuesta.get("tipo")
                    if tipo_resp == MSG_ACK:
                        if mov == "ENTRADA":
                            self.vehiculos_dentro.append(placa)
                        elif mov == "SALIDA" and placa in self.vehiculos_dentro:
                            self.vehiculos_dentro.remove(placa)

                        libres = respuesta.get("libres", "?")
                        print(f"[{self.garita_id}] {mov:7s} {placa} -> ACK (Libres en {self.zona}: {libres})")

                    elif tipo_resp == MSG_NACK:
                        motivo = respuesta.get("motivo", "DESCONOCIDO")
                        print(f"[{self.garita_id}] {mov:7s} {placa} -> NACK (Motivo: {motivo})")
                        # Si el servidor dice que la salida no tenía entrada previa, limpiamos localmente
                        if motivo == "SALIDA_SIN_ENTRADA" and placa in self.vehiculos_dentro:
                            self.vehiculos_dentro.remove(placa)
                    else:
                        print(f"[{self.garita_id}] Respuesta inesperada: {respuesta}")

                    time.sleep(intervalo_eventos)

                except (ConnectionError, OSError) as exc:
                    print(f"[TCP-{self.garita_id}] Se perdió la conexión con el central: {exc}")
                    self._cerrar_tcp()
                    # En la siguiente iteración entrará automáticamente a conectar_tcp_con_reintentos()

        except KeyboardInterrupt:
            print(f"\n[DETENIDO] Garita {self.garita_id} cerrada por el usuario.")
        finally:
            self.ejecutando = False
            self._cerrar_tcp()
            self.sock_udp.close()


def main():
    parser = argparse.ArgumentParser(description="Simulador de Garita ParkUPS (Cliente TCP + UDP)")
    parser.add_argument("--host", required=True, help="IP del servidor central (ej. 127.0.0.1 o IP en red)")
    parser.add_argument("--port-tcp", type=int, default=5001, help="Puerto TCP de garitas en el central (default: 5001)")
    parser.add_argument("--port-udp", type=int, default=5003, help="Puerto UDP en el central (default: 5003)")
    parser.add_argument("--garita", required=True, help="Identificador único de la garita (ej. G-A1, G-B1)")
    parser.add_argument("--zona", required=True, choices=["A", "B", "C", "a", "b", "c"], help="Zona de parqueo (A, B o C)")
    parser.add_argument("--tasa", type=float, default=12.0, help="Eventos por minuto a generar (default: 12.0)")
    parser.add_argument("--intervalo-latido", type=float, default=2.0, help="Segundos entre latidos UDP (default: 2.0)")

    args = parser.parse_args()

    simulador = SimuladorGarita(
        host=args.host,
        port_tcp=args.port_tcp,
        port_udp=args.port_udp,
        garita_id=args.garita,
        zona=args.zona,
        tasa=args.tasa,
        intervalo_latido=args.intervalo_latido,
    )
    simulador.iniciar()


if __name__ == "__main__":
    main()