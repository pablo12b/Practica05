"""
Versión SECUENCIAL del sistema de monitoreo ambiental.

Sirve como referencia (Ts) para calcular el aceleramiento frente a la versión
MPI. Ejecuta la misma lógica que la paralela pero en un solo proceso.

Uso:
    python simulador_secuencial.py --estaciones 12 --ciclos 5
"""
import time
import argparse
from typing import List

from modelo import (AnalizadorDatos, AlertaAmbiental, crear_estaciones,
                    combinar_estadisticas, formatear_estadisticas)


class ControladorSecuencial:
    def __init__(self, num_estaciones: int, intensidad: int = 800_000):
        self.estaciones = crear_estaciones(num_estaciones)
        self.analizador = AnalizadorDatos(intensidad=intensidad)

    def ejecutar_simulacion(self, ciclos: int, verbose: bool = True):
        inicio = time.perf_counter()
        stats_globales = {"total_mediciones": 0, "total_alertas": 0, "por_variable": {}}
        todas_las_alertas: List[AlertaAmbiental] = []

        for ciclo in range(1, ciclos + 1):
            if verbose:
                print(f"Procesando Ciclo {ciclo}...")
            mediciones_ciclo = []
            for estacion in self.estaciones:
                mediciones_ciclo.extend(estacion.generar_mediciones(ciclo))
            stats, alertas = self.analizador.procesar_mediciones(mediciones_ciclo)
            combinar_estadisticas(stats_globales, stats)
            todas_las_alertas.extend(alertas)

        tiempo_total = time.perf_counter() - inicio
        return tiempo_total, stats_globales, todas_las_alertas


def main():
    ap = argparse.ArgumentParser(description="Simulación ambiental secuencial")
    ap.add_argument("--estaciones", type=int, default=12)
    ap.add_argument("--ciclos", type=int, default=5)
    ap.add_argument("--intensidad", type=int, default=800_000,
                    help="Iteraciones de carga de CPU por medición")
    ap.add_argument("--quiet", action="store_true")
    args = ap.parse_args()

    if not args.quiet:
        print("--- Iniciando Simulación SECUENCIAL ---")
        print(f"Estaciones: {args.estaciones} | Ciclos: {args.ciclos}")

    ctrl = ControladorSecuencial(args.estaciones, intensidad=args.intensidad)
    tiempo, stats, alertas = ctrl.ejecutar_simulacion(
        args.ciclos, verbose=not args.quiet
    )

    if not args.quiet:
        print("\n" + "=" * 55)
        print(" RESULTADOS SECUENCIALES")
        print("=" * 55)
        print(f"Tiempo Total (Ts)   : {tiempo:.4f} segundos")
        print(f"Mediciones Totales  : {stats['total_mediciones']}")
        print(f"Alertas Generadas   : {len(alertas)}")
        print("-" * 55)
        print(" Estadísticas globales por variable:")
        print(formatear_estadisticas(stats))
        print("=" * 55)

    # Línea parseable por benchmark.py
    print(f"RESULT modo=secuencial procesos=1 tiempo={tiempo:.6f} "
          f"mediciones={stats['total_mediciones']} alertas={len(alertas)}")


if __name__ == "__main__":
    main()
