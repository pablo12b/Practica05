import time
import random
import math
from datetime import datetime
from dataclasses import dataclass
from typing import List, Dict
from mpi4py import MPI

# =============================================================================
# CLASES DE DATOS Y LÓGICA (Idénticas a la versión secuencial)
# =============================================================================
@dataclass
class Medicion:
    estacion_id: str
    zona: str
    variable: str
    valor: float
    ciclo: int
    proceso_origen: int
    timestamp: str

@dataclass
class AlertaAmbiental:
    estacion_id: str
    variable: str
    valor: float
    mensaje: str
    ciclo: int

class EstacionAmbiental:
    def __init__(self, id_estacion: str, zona: str):
        self.id_estacion = id_estacion
        self.zona = zona
        self.variables = ["Temperatura", "Humedad", "Ruido", "CO2", "PM2.5", "PM10"]

    def generar_mediciones(self, ciclo: int, rank_origen: int) -> List[Medicion]:
        mediciones = []
        ahora = datetime.now().strftime("%H:%M:%S")
        for var in self.variables:
            if var == "Temperatura": valor = random.uniform(10.0, 38.0)
            elif var == "Humedad": valor = random.uniform(30.0, 95.0)
            elif var == "Ruido": valor = random.uniform(40.0, 110.0)
            elif var == "CO2": valor = random.uniform(350.0, 1500.0)
            elif var == "PM2.5": valor = random.uniform(5.0, 70.0)
            else: valor = random.uniform(10.0, 100.0)
            mediciones.append(Medicion(self.id_estacion, self.zona, var, valor, ciclo, rank_origen, ahora))
        return mediciones

class AnalizadorDatos:
    def __init__(self):
        self.umbrales = {"Temperatura": 33.0, "Ruido": 90.0, "CO2": 1000.0, "PM2.5": 50.0, "PM10": 75.0}

    def _carga_computacional_pesada(self):
        res = 0.0
        for i in range(1, 800000):
            res += math.sqrt(i)
        return res

    def procesar_mediciones(self, mediciones: List[Medicion]) -> tuple[Dict, List[AlertaAmbiental]]:
        alertas = []
        for med in mediciones:
            self._carga_computacional_pesada()
            umbral = self.umbrales.get(med.variable)
            if umbral and med.valor > umbral:
                alertas.append(AlertaAmbiental(med.estacion_id, med.variable, med.valor, f"Crítico: {med.variable}", med.ciclo))
        
        return {"total_mediciones": len(mediciones)}, alertas


# =============================================================================
# LÓGICA PARALELA CON MPI (SPMD)
# =============================================================================
def ejecutar_simulacion_mpi(ciclos: int, num_estaciones: int):
    # 1. Inicialización de MPI
    comm = MPI.COMM_WORLD
    rank = comm.Get_rank()
    size = comm.Get_size()

    # Variables locales para cada proceso
    analizador = AnalizadorDatos()
    total_mediciones_locales = 0
    alertas_globales = [] if rank == 0 else None

    # 2. PROCESO PRINCIPAL (COORDINADOR - Rank 0) prepara los datos
    if rank == 0:
        print(f"--- Iniciando Simulación MPI con {size} procesos ---")
        inicio_tiempo = time.perf_counter()
        
        zonas = ["Norte", "Sur", "Centro", "Este", "Oeste", "Industrial"]
        todas_estaciones = [EstacionAmbiental(f"EST-{i+1:02d}", zonas[i % len(zonas)]) for i in range(num_estaciones)]
        
        # Dividir las estaciones en sublistas equitativas para cada proceso
        chunk_size = math.ceil(len(todas_estaciones) / size)
        chunks = [todas_estaciones[i:i + chunk_size] for i in range(0, len(todas_estaciones), chunk_size)]
        
        # Rellenar con listas vacías si hay más procesos que estaciones
        while len(chunks) < size:
            chunks.append([])
    else:
        chunks = None

    # 3. COMUNICACIÓN COLECTIVA: Repartir trabajo
    # El Rank 0 envía una sublista de estaciones a cada Rank (incluyéndose a sí mismo)
    estaciones_asignadas = comm.scatter(chunks, root=0)

    # 4. CICLO DE SIMULACIÓN DISTRIBUIDA
    for ciclo in range(1, ciclos + 1):
        if rank == 0:
            print(f"Procesando Ciclo {ciclo}...")

        # A. Trabajadores (y Coordinador) generan y procesan sus datos localmente
        mediciones_ciclo = []
        for est in estaciones_asignadas:
            mediciones_ciclo.extend(est.generar_mediciones(ciclo, rank_origen=rank))

        # ¡Aquí ocurre el paralelismo! La carga de CPU se divide entre las PCs
        stats, alertas_ciclo = analizador.procesar_mediciones(mediciones_ciclo)
        total_mediciones_locales += stats["total_mediciones"]

        # 5. COMUNICACIÓN PUNTO A PUNTO: Enviar Alertas al Coordinador
        if rank != 0:
            # Los trabajadores envían sus alertas al Rank 0
            comm.send(alertas_ciclo, dest=0, tag=ciclo)
        else:
            # El coordinador consolida sus propias alertas
            alertas_consolidadas = list(alertas_ciclo)
            # El coordinador recibe las alertas de los demás procesos
            for i in range(1, size):
                alertas_recibidas = comm.recv(source=i, tag=ciclo)
                alertas_consolidadas.extend(alertas_recibidas)
            
            alertas_globales.extend(alertas_consolidadas)

    # 6. COMUNICACIÓN COLECTIVA: Consolidar estadísticas
    # Sumar el total de mediciones de todos los procesos en el Rank 0
    total_mediciones_red = comm.reduce(total_mediciones_locales, op=MPI.SUM, root=0)

    # 7. RESULTADOS FINALES (Solo el Coordinador imprime)
    if rank == 0:
        fin_tiempo = time.perf_counter()
        tiempo_total = fin_tiempo - inicio_tiempo
        
        print("\n" + "="*45)
        print(" RESULTADOS MPI (PARALELOS)")
        print("="*45)
        print(f"Nodos/Procesos      : {size}")
        print(f"Tiempo Total (Tp)   : {tiempo_total:.4f} segundos")
        print(f"Mediciones Totales  : {total_mediciones_red}")
        print(f"Alertas Generadas   : {len(alertas_globales)}")
        print("="*45)
        
        if alertas_globales:
            print("\nÚltimas 3 alertas consolidadas en el clúster:")
            for alerta in alertas_globales[-3:]:
                print(f" [!] {alerta.estacion_id} - {alerta.variable}: {alerta.mensaje} (Ciclo {alerta.ciclo})")

if __name__ == "__main__":
    # Prueba base: 12 estaciones, 5 ciclos (Mismos parámetros que secuencial)
    ejecutar_simulacion_mpi(ciclos=5, num_estaciones=12)