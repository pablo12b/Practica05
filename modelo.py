"""
Modelo de dominio del sistema de monitoreo ambiental urbano.

Contiene las clases compartidas por la versión secuencial y la paralela (MPI),
de modo que ambas ejecuten EXACTAMENTE la misma lógica de negocio y la
comparación de rendimiento sea justa.

Diseño (POO):
  - Medicion          : dato inmutable de una variable ambiental en un ciclo.
  - AlertaAmbiental   : evento generado cuando una medición supera un umbral.
  - EstacionAmbiental : fuente de datos de una zona; genera mediciones.
  - AnalizadorDatos   : procesa mediciones (carga de CPU) y detecta alertas.
"""
import math
import random
from datetime import datetime
from dataclasses import dataclass, field
from typing import List, Dict, Tuple

VARIABLES = ["Temperatura", "Humedad", "Ruido", "CO2", "PM2.5", "PM10"]
ZONAS = ["Norte", "Sur", "Centro", "Este", "Oeste", "Industrial"]

# Rangos de generación por variable (mín, máx).
_RANGOS = {
    "Temperatura": (10.0, 38.0),
    "Humedad": (30.0, 95.0),
    "Ruido": (40.0, 110.0),
    "CO2": (350.0, 1500.0),
    "PM2.5": (5.0, 70.0),
    "PM10": (10.0, 100.0),
}

# Umbrales que disparan una alerta ambiental.
UMBRALES = {
    "Temperatura": 33.0,
    "Ruido": 90.0,
    "CO2": 1000.0,
    "PM2.5": 50.0,
    "PM10": 75.0,
}


@dataclass
class Medicion:
    estacion_id: str
    zona: str
    variable: str
    valor: float
    ciclo: int
    proceso_origen: int          # rank MPI que la generó/procesó (0 en secuencial)
    timestamp: str = field(default="")


@dataclass
class AlertaAmbiental:
    estacion_id: str
    zona: str
    variable: str
    valor: float
    mensaje: str
    ciclo: int
    proceso_origen: int


class EstacionAmbiental:
    """Estación ubicada en una zona; genera mediciones de todas las variables."""

    def __init__(self, id_estacion: str, zona: str, variables: List[str] = None):
        self.id_estacion = id_estacion
        self.zona = zona
        self.variables = variables if variables is not None else list(VARIABLES)

    def generar_mediciones(self, ciclo: int, rank_origen: int = 0) -> List[Medicion]:
        ahora = datetime.now().strftime("%H:%M:%S")
        mediciones = []
        for var in self.variables:
            lo, hi = _RANGOS[var]
            valor = random.uniform(lo, hi)
            mediciones.append(
                Medicion(self.id_estacion, self.zona, var, valor, ciclo, rank_origen, ahora)
            )
        return mediciones


class AnalizadorDatos:
    """
    Procesa mediciones y detecta alertas.

    _carga_computacional_pesada() simula un análisis costoso (p. ej. modelo de
    dispersión de contaminantes). Es lo que hace que valga la pena paralelizar:
    sin carga real de CPU la comunicación por red dominaría y el speedup sería
    negativo.
    """

    def __init__(self, intensidad: int = 800_000, umbrales: Dict[str, float] = None):
        self.intensidad = intensidad
        self.umbrales = umbrales if umbrales is not None else dict(UMBRALES)

    def _carga_computacional_pesada(self) -> float:
        res = 0.0
        for i in range(1, self.intensidad):
            res += math.sqrt(i)
        return res

    def procesar_mediciones(
        self, mediciones: List[Medicion]
    ) -> Tuple[Dict, List[AlertaAmbiental]]:
        """
        Devuelve (estadísticas, alertas). Las estadísticas incluyen, por
        variable ambiental: n, suma, mínimo y máximo (suficiente para derivar
        la media local y combinar estadísticas globales entre procesos).
        """
        alertas: List[AlertaAmbiental] = []
        por_variable: Dict[str, Dict[str, float]] = {}
        for med in mediciones:
            self._carga_computacional_pesada()
            v = por_variable.setdefault(
                med.variable, {"n": 0, "suma": 0.0, "min": float("inf"), "max": float("-inf")}
            )
            v["n"] += 1
            v["suma"] += med.valor
            v["min"] = min(v["min"], med.valor)
            v["max"] = max(v["max"], med.valor)
            umbral = self.umbrales.get(med.variable)
            if umbral is not None and med.valor > umbral:
                alertas.append(
                    AlertaAmbiental(
                        estacion_id=med.estacion_id,
                        zona=med.zona,
                        variable=med.variable,
                        valor=med.valor,
                        mensaje=f"Nivel crítico de {med.variable} ({med.valor:.1f})",
                        ciclo=med.ciclo,
                        proceso_origen=med.proceso_origen,
                    )
                )
        stats = {
            "total_mediciones": len(mediciones),
            "total_alertas": len(alertas),
            "por_variable": por_variable,
        }
        return stats, alertas


def combinar_estadisticas(destino: Dict, otro: Dict) -> Dict:
    """
    Combina in-place las estadísticas por variable de `otro` en `destino`.
    Sirve tanto para acumular ciclos localmente como para consolidar las
    estadísticas locales de varios procesos MPI en las globales.
    """
    destino["total_mediciones"] = destino.get("total_mediciones", 0) + otro["total_mediciones"]
    destino["total_alertas"] = destino.get("total_alertas", 0) + otro["total_alertas"]
    pv = destino.setdefault("por_variable", {})
    for var, s in otro["por_variable"].items():
        d = pv.setdefault(var, {"n": 0, "suma": 0.0, "min": float("inf"), "max": float("-inf")})
        d["n"] += s["n"]
        d["suma"] += s["suma"]
        d["min"] = min(d["min"], s["min"])
        d["max"] = max(d["max"], s["max"])
    return destino


def formatear_estadisticas(stats: Dict) -> str:
    """Tabla de texto con media/mín/máx por variable ambiental."""
    lineas = [f"{'Variable':<12} {'n':>6} {'Media':>10} {'Mín':>10} {'Máx':>10}"]
    for var in VARIABLES:
        s = stats.get("por_variable", {}).get(var)
        if not s or s["n"] == 0:
            continue
        media = s["suma"] / s["n"]
        lineas.append(f"{var:<12} {s['n']:>6} {media:>10.2f} {s['min']:>10.2f} {s['max']:>10.2f}")
    return "\n".join(lineas)


def crear_estaciones(num_estaciones: int) -> List[EstacionAmbiental]:
    """Fábrica: crea N estaciones repartidas cíclicamente entre las zonas."""
    return [
        EstacionAmbiental(f"EST-{i + 1:02d}", ZONAS[i % len(ZONAS)])
        for i in range(num_estaciones)
    ]
