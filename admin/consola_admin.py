import argparse
import os
import socket
import sys
from typing import Any, Dict

# Permite importar 'comun.protocolo' desde la raíz del proyecto
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from comun.protocolo import (
    MSG_ADMIN_REQ,
    enviar_tcp,
    recibir_tcp,
)


class ClienteAdmin:
    def __init__(self, host: str, port_tcp: int):
        self.host = host
        self.port_tcp = port_tcp
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)

    def conectar(self) -> None:
        self.sock.settimeout(5.0)
        self.sock.connect((self.host, self.port_tcp))
        self.sock.settimeout(None)
        print(f"[ADMIN] Conectado al Servidor Central en {self.host}:{self.port_tcp}")

    def enviar_comando(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        enviar_tcp(self.sock, payload)
        return recibir_tcp(self.sock)

    @staticmethod
    def mostrar_ayuda() -> None:
        print("\nComandos disponibles:")
        print("  CONSULTAR [zona]     -> Consulta una zona (ej. CONSULTAR A) o todas (CONSULTAR)")
        print("  CAPACIDAD zona n     -> Cambia capacidad de la zona (ej. CAPACIDAD B 5)")
        print("  BLOQUEAR zona        -> Bloquea entradas en la zona (ej. BLOQUEAR A)")
        print("  DESBLOQUEAR zona     -> Habilita entradas en la zona (ej. DESBLOQUEAR A)")
        print("  HISTORIAL n          -> Muestra los últimos n eventos (ej. HISTORIAL 10)")
        print("  AYUDA                -> Muestra este menú")
        print("  SALIR                -> Cierra la consola administrativa\n")

    def ejecutar_consola(self) -> None:
        self.mostrar_ayuda()

        try:
            while True:
                entrada = input("admin@parkups> ").strip()
                if not entrada:
                    continue

                partes = entrada.split()
                cmd = partes[0].upper()

                if cmd in ("SALIR", "EXIT", "QUIT"):
                    print("[ADMIN] Cerrando sesión...")
                    break

                if cmd in ("AYUDA", "HELP"):
                    self.mostrar_ayuda()
                    continue

                # Construcción del mensaje según comando (C6)
                req: Dict[str, Any] = {"tipo": MSG_ADMIN_REQ, "comando": cmd}

                if cmd == "CONSULTAR":
                    if len(partes) >= 2:
                        req["zona"] = partes[1].upper()

                elif cmd == "CAPACIDAD":
                    if len(partes) != 3 or not partes[2].isdigit():
                        print("Uso correcto: CAPACIDAD <zona> <numero_entero> (ej. CAPACIDAD B 4)")
                        continue
                    req["zona"] = partes[1].upper()
                    req["valor"] = int(partes[2])

                elif cmd in ("BLOQUEAR", "DESBLOQUEAR"):
                    if len(partes) != 2:
                        print(f"Uso correcto: {cmd} <zona> (ej. {cmd} A)")
                        continue
                    req["zona"] = partes[1].upper()

                elif cmd == "HISTORIAL":
                    n = 10
                    if len(partes) >= 2:
                        if not partes[1].isdigit():
                            print("Uso correcto: HISTORIAL <numero> (ej. HISTORIAL 5)")
                            continue
                        n = int(partes[1])
                    req["valor"] = n

                else:
                    print(f"Comando no reconocido: '{cmd}'. Escribe AYUDA para ver las opciones.")
                    continue

                # Envío por TCP y presentación de respuesta
                resp = self.enviar_comando(req)
                if not resp.get("ok"):
                    print(f"[ERROR] {resp.get('error', 'Operación rechazada por el servidor.')}")
                    continue

                if cmd == "CONSULTAR":
                    datos = resp.get("datos", {})
                    print(f"\n{'ZONA':<8} {'CAPACIDAD':<11} {'OCUPADOS':<10} {'LIBRES':<8} {'ESTADO'}")
                    print("-" * 52)
                    for z, info in sorted(datos.items()):
                        est = "BLOQUEADA" if info["bloqueada"] else "ACTIVA"
                        print(f"Zona {z:<3} {info['capacidad']:<11} {info['ocupados']:<10} {info['libres']:<8} {est}")
                    print()

                elif cmd == "HISTORIAL":
                    eventos = resp.get("historial", [])
                    total = resp.get("total_registrados", 0)
                    print(f"\n--- Últimos {len(eventos)} eventos (Total acumulado en sesión: {total}) ---")
                    if not eventos:
                        print("  (Sin eventos registrados)")
                    for ev in eventos:
                        print(
                            f"  [{ev['ts']}] Garita {ev['garita']} | Zona {ev['zona']} | "
                            f"{ev['mov']:<7} | Placa: {ev['placa']}"
                        )
                    print()

                else:
                    print(f"[OK] {resp.get('mensaje', 'Operación aplicada.')}")

        except (ConnectionError, OSError) as exc:
            print(f"\n[ERROR DE RED] Se perdió la conexión con el servidor central: {exc}")
        except KeyboardInterrupt:
            print("\n[ADMIN] Sesión interrumpida.")
        finally:
            self.sock.close()


def main():
    parser = argparse.ArgumentParser(description="Cliente de Administración ParkUPS (TCP)")
    parser.add_argument("--host", required=True, help="IP del servidor central")
    parser.add_argument("--port-tcp", type=int, default=5002, help="Puerto TCP de administración (default: 5002)")

    args = parser.parse_args()
    cliente = ClienteAdmin(host=args.host, port_tcp=args.port_tcp)

    try:
        cliente.conectar()
        cliente.ejecutar_consola()
    except OSError as exc:
        print(f"[ERROR] No se pudo conectar al servidor de administración en {args.host}:{args.port_tcp} -> {exc}")


if __name__ == "__main__":
    main()