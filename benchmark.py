"""
Benchmark: compara la versión secuencial (Ts) contra la MPI (Tp) para varios
números de procesos y calcula aceleramiento (S) y eficiencia (E).

    S = Ts / Tp
    E = S / p

Uso local:
    python benchmark.py --estaciones 12 --ciclos 5 --procesos 1 2 4

En clúster (reparte los procesos entre los nodos del hostfile):
    python benchmark.py --estaciones 24 --ciclos 5 --procesos 1 2 4 6 \
        --hostfile cluster/hosts.txt

El intérprete usado para lanzar mpiexec y el secuencial se toma de --python
(por defecto el mismo que corre este script).
"""
import re
import sys
import csv
import time
import argparse
import subprocess

RESULT_RE = re.compile(r"tiempo=([0-9.]+)\s+mediciones=(\d+)\s+alertas=(\d+)")


def parse_result(salida: str):
    for linea in reversed(salida.splitlines()):
        if linea.startswith("RESULT "):
            m = RESULT_RE.search(linea)
            if m:
                return float(m.group(1)), int(m.group(2)), int(m.group(3))
    raise RuntimeError("No se encontró línea RESULT en la salida:\n" + salida)


def run(cmd):
    p = subprocess.run(cmd, capture_output=True, text=True)
    if p.returncode != 0:
        sys.stderr.write(p.stdout + p.stderr)
        raise RuntimeError(f"Falló: {' '.join(cmd)}")
    return parse_result(p.stdout)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--estaciones", type=int, default=12)
    ap.add_argument("--ciclos", type=int, default=5)
    ap.add_argument("--intensidad", type=int, default=800_000)
    ap.add_argument("--procesos", type=int, nargs="+", default=[1, 2, 4])
    ap.add_argument("--python", default=sys.executable)
    ap.add_argument("--mpiexec", default="mpiexec")
    ap.add_argument("--hostfile", default=None)
    ap.add_argument("--csv", default="resultados.csv")
    args = ap.parse_args()

    comun = ["--estaciones", str(args.estaciones), "--ciclos", str(args.ciclos),
             "--intensidad", str(args.intensidad)]

    print(f"Benchmark: {args.estaciones} estaciones, {args.ciclos} ciclos, "
          f"intensidad={args.intensidad}")
    print("Midiendo secuencial (Ts)...")
    ts, mediciones, _ = run([args.python, "simulador_secuencial.py", "--quiet"] + comun)
    print(f"  Ts = {ts:.4f} s  ({mediciones} mediciones)\n")

    filas = []
    for p in args.procesos:
        cmd = [args.mpiexec, "-n", str(p)]
        if args.hostfile:
            cmd += ["-hostfile", args.hostfile]
        cmd += [args.python, "simulador_mpi.py"] + comun
        print(f"Midiendo MPI con {p} proceso(s)...")
        tp, _, _ = run(cmd)
        speedup = ts / tp
        eficiencia = speedup / p
        print(f"  Tp = {tp:.4f} s | S = {speedup:.3f} | E = {eficiencia:.3f}")
        filas.append((p, ts, tp, speedup, eficiencia, mediciones))

    # Tabla
    print("\n" + "=" * 68)
    print(f"{'Procesos':>8} | {'Ts (s)':>9} | {'Tp (s)':>9} | "
          f"{'Speedup':>8} | {'Eficiencia':>10} | {'Mediciones':>10}")
    print("-" * 68)
    for p, ts_, tp, s, e, med in filas:
        print(f"{p:>8} | {ts_:>9.4f} | {tp:>9.4f} | {s:>8.3f} | "
              f"{e:>10.3f} | {med:>10}")
    print("=" * 68)

    with open(args.csv, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["procesos", "Ts", "Tp", "speedup", "eficiencia", "mediciones"])
        w.writerows(filas)
    print(f"\nResultados guardados en {args.csv}")


if __name__ == "__main__":
    main()
