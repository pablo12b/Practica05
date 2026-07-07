"""
Versión PARALELA (MPI / SPMD) del sistema de monitoreo ambiental.

Modelo de ejecución
    El mismo programa lo ejecutan `size` procesos. El rank 0 es el COORDINADOR;
    los demás son TRABAJADORES.

Distribución del trabajo
    Las estaciones se reparten entre los procesos con `scatter` (colectiva).
    Cada proceso genera y procesa SOLO sus estaciones -> el trabajo se divide,
    no se duplica (requisito de la práctica).

Comunicación utilizada
    - Colectiva `scatter`  : el coordinador reparte las estaciones.
    - Punto a punto `send/recv` : cada trabajador envía sus alertas al coordinador.
    - Colectiva `reduce`   : se suma el total de mediciones de todos los procesos.
    - Colectiva `gather`   : se recolecta a qué host fue cada rank (evidencia clúster).

Uso:
    mpiexec -n 4 python simulador_mpi.py --estaciones 12 --ciclos 5
    mpiexec -n 4 -hostfile cluster/hosts.txt python simulador_mpi.py ...
"""
import time
import math
import argparse

from mpi4py import MPI

from modelo import (AnalizadorDatos, crear_estaciones,
                    combinar_estadisticas, formatear_estadisticas)


def repartir_estaciones(estaciones, size):
    """Divide la lista de estaciones en `size` bloques ~equitativos."""
    chunk = math.ceil(len(estaciones) / size) if size else 0
    bloques = [estaciones[i:i + chunk] for i in range(0, len(estaciones), chunk)] if chunk else []
    while len(bloques) < size:      # más procesos que estaciones -> bloques vacíos
        bloques.append([])
    return bloques[:size]


def ejecutar_simulacion_mpi(ciclos, num_estaciones, intensidad):
    comm = MPI.COMM_WORLD
    rank = comm.Get_rank()
    size = comm.Get_size()
    host = MPI.Get_processor_name()

    analizador = AnalizadorDatos(intensidad=intensidad)
    total_mediciones_local = 0
    # ESTADÍSTICAS LOCALES: cada proceso acumula solo las de SUS estaciones.
    stats_local = {"total_mediciones": 0, "total_alertas": 0, "por_variable": {}}

    # --- COORDINADOR prepara y reparte el trabajo ---
    if rank == 0:
        inicio = time.perf_counter()
        print(f"--- Simulación MPI: {size} procesos | "
              f"{num_estaciones} estaciones | {ciclos} ciclos ---")
        bloques = repartir_estaciones(crear_estaciones(num_estaciones), size)
    else:
        bloques = None

    # COLECTIVA: repartir estaciones a cada rank
    estaciones_asignadas = comm.scatter(bloques, root=0)

    alertas_globales = [] if rank == 0 else None

    # --- Bucle de simulación distribuida ---
    for ciclo in range(1, ciclos + 1):
        if rank == 0:
            print(f"Procesando Ciclo {ciclo}...")

        mediciones_ciclo = []
        for est in estaciones_asignadas:
            mediciones_ciclo.extend(est.generar_mediciones(ciclo, rank_origen=rank))

        stats, alertas_ciclo = analizador.procesar_mediciones(mediciones_ciclo)
        total_mediciones_local += stats["total_mediciones"]
        combinar_estadisticas(stats_local, stats)

        # PUNTO A PUNTO: trabajadores envían alertas al coordinador
        if rank != 0:
            comm.send(alertas_ciclo, dest=0, tag=ciclo)
        else:
            alertas_globales.extend(alertas_ciclo)
            for origen in range(1, size):
                alertas_globales.extend(comm.recv(source=origen, tag=ciclo))

    # COLECTIVA: consolidar total de mediciones en el coordinador
    total_mediciones_red = comm.reduce(total_mediciones_local, op=MPI.SUM, root=0)
    # COLECTIVA: recolectar host y ESTADÍSTICAS LOCALES de cada rank; el
    # coordinador las combina en las ESTADÍSTICAS GLOBALES del clúster.
    recolectado = comm.gather((rank, host, stats_local), root=0)

    if rank == 0:
        stats_globales = {"total_mediciones": 0, "total_alertas": 0, "por_variable": {}}
        for _, _, s in recolectado:
            combinar_estadisticas(stats_globales, s)
        tiempo_total = time.perf_counter() - inicio
        print("\n" + "=" * 50)
        print(" RESULTADOS MPI (PARALELOS)")
        print("=" * 50)
        print(f"Procesos            : {size}")
        print(f"Tiempo Total (Tp)   : {tiempo_total:.4f} segundos")
        print(f"Mediciones Totales  : {total_mediciones_red}")
        print(f"Alertas Generadas   : {len(alertas_globales)}")
        print("-" * 50)
        print(" Distribución del trabajo por proceso (stats locales):")
        for r, h, s in sorted(recolectado):
            print(f"   rank {r:2d} @ {h:<20} -> {s['total_mediciones']} mediciones, "
                  f"{s['total_alertas']} alertas")
        print("-" * 50)
        print(" Estadísticas globales por variable (consolidadas):")
        print(formatear_estadisticas(stats_globales))
        print("=" * 50)
        if alertas_globales:
            print("\nÚltimas 3 alertas consolidadas en el clúster:")
            for a in alertas_globales[-3:]:
                print(f" [!] {a.estacion_id} ({a.zona}) - {a.mensaje} "
                      f"[ciclo {a.ciclo}, rank {a.proceso_origen}]")

        print(f"RESULT modo=mpi procesos={size} tiempo={tiempo_total:.6f} "
              f"mediciones={total_mediciones_red} alertas={len(alertas_globales)}")


def main():
    ap = argparse.ArgumentParser(description="Simulación ambiental MPI (SPMD)")
    ap.add_argument("--estaciones", type=int, default=12)
    ap.add_argument("--ciclos", type=int, default=5)
    ap.add_argument("--intensidad", type=int, default=800_000)
    args = ap.parse_args()
    ejecutar_simulacion_mpi(args.ciclos, args.estaciones, args.intensidad)


if __name__ == "__main__":
    main()
