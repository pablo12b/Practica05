import time
import random
import math
from datetime import datetime
from dataclasses import dataclass
from typing import List, Dict

@dataclass
class Medicion:
    estacion_id: str
    zona: str
    variable: str
    valor: float
    ciclo: int
    proceso_origen: int  # Preparado para MPI (0 en secuencial)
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

    def generar_mediciones(self, ciclo: int, rank_origen: int = 0) -> List[Medicion]:
        """Genera mediciones simuladas para un ciclo específico."""
        mediciones = []
        ahora = datetime.now().strftime("%H:%M:%S")
        
        for var in self.variables:
            # Rangos simulados
            if var == "Temperatura": valor = random.uniform(10.0, 38.0)
            elif var == "Humedad": valor = random.uniform(30.0, 95.0)
            elif var == "Ruido": valor = random.uniform(40.0, 110.0)
            elif var == "CO2": valor = random.uniform(350.0, 1500.0)
            elif var == "PM2.5": valor = random.uniform(5.0, 70.0)
            else: valor = random.uniform(10.0, 100.0) # PM10
            
            mediciones.append(Medicion(self.id_estacion, self.zona, var, valor, ciclo, rank_origen, ahora))
            
        return mediciones

class AnalizadorDatos:
    def __init__(self):
        # Umbrales para generar alertas
        self.umbrales = {
            "Temperatura": 33.0,
            "Ruido": 90.0,
            "CO2": 1000.0,
            "PM2.5": 50.0,
            "PM10": 75.0
        }

    def _carga_computacional_pesada(self):
        """
        Simula un procesamiento complejo (Ej: cálculo de dispersión de gases).
        VITAL: Sin esto, la comunicación por red en MPI será más lenta que el procesamiento,
        y el Speedup de la práctica será negativo.
        """
        res = 0.0
        for i in range(1, 800000):
            res += math.sqrt(i)
        return res

    def procesar_mediciones(self, mediciones: List[Medicion]) -> tuple[Dict, List[AlertaAmbiental]]:
        """Procesa una lista de mediciones, aplica carga CPU y detecta alertas."""
        alertas = []
        stats = {}
        
        for med in mediciones:
            # Simulamos el análisis matemático pesado por CADA medición
            self._carga_computacional_pesada()
            
            # Verificamos alertas
            umbral = self.umbrales.get(med.variable)
            if umbral and med.valor > umbral:
                alertas.append(AlertaAmbiental(
                    estacion_id=med.estacion_id,
                    variable=med.variable,
                    valor=med.valor,
                    mensaje=f"Nivel Crítico de {med.variable}",
                    ciclo=med.ciclo
                ))
                
        # Aquí se podrían calcular promedios reales, pero para el ej. retornamos conteos
        stats["total_mediciones"] = len(mediciones)
        stats["total_alertas"] = len(alertas)
        return stats, alertas

class ControladorSecuencial:
    def __init__(self, num_estaciones: int):
        # Creamos las estaciones
        zonas = ["Norte", "Sur", "Centro", "Este", "Oeste", "Industrial"]
        self.estaciones = [
            EstacionAmbiental(f"EST-{i+1:02d}", zonas[i % len(zonas)]) 
            for i in range(num_estaciones)
        ]
        self.analizador = AnalizadorDatos()

    def ejecutar_simulacion(self, ciclos: int):
        print(f"--- Iniciando Simulación SECUENCIAL ---")
        print(f"Estaciones: {len(self.estaciones)} | Ciclos: {ciclos}")
        
        inicio = time.perf_counter()
        total_mediciones = 0
        todas_las_alertas = []

        for ciclo in range(1, ciclos + 1):
            print(f"Procesando Ciclo {ciclo}...")
            
            # 1. Generar datos (Secuencialmente, estación por estación)
            mediciones_ciclo = []
            for estacion in self.estaciones:
                mediciones_ciclo.extend(estacion.generar_mediciones(ciclo))
            
            # 2. Procesar datos (Carga de CPU pesada en el proceso principal)
            stats, alertas = self.analizador.procesar_mediciones(mediciones_ciclo)
            
            total_mediciones += stats["total_mediciones"]
            todas_las_alertas.extend(alertas)

        fin = time.perf_counter()
        tiempo_total = fin - inicio

        print("\n" + "="*45)
        print(" RESULTADOS SECUENCIALES")
        print("="*45)
        print(f"Tiempo Total (Ts)   : {tiempo_total:.4f} segundos")
        print(f"Mediciones Totales  : {total_mediciones}")
        print(f"Alertas Generadas   : {len(todas_las_alertas)}")
        print("="*45)

if __name__ == "__main__":
    # Prueba base: 12 estaciones, 5 ciclos.
    # Como es secuencial, tardará bastante debido al math.sqrt en el analizador.
    app = ControladorSecuencial(num_estaciones=12)
    app.ejecutar_simulacion(ciclos=5)