OBJETIVOS
Aplicar el modelo de programación paralela basado en el paso de mensajes.

Diseñar una solución paralela utilizando MPI sobre un clúster de computadoras.

Distribuir tareas de procesamiento entre varios nodos o procesos.

Implementar comunicación entre procesos mediante mpi4py.

Evaluar el rendimiento de una solución secuencial frente a una solución paralela.

Analizar el impacto de la distribución del trabajo, la comunicación y la sincronización en un entorno de memoria distribuida.

CASO DE ESTUDIO
Se deberá desarrollar una aplicación paralela para un sistema de monitoreo ambiental urbano.

El sistema simulará estaciones ambientales ubicadas en diferentes zonas de una ciudad. Cada estación generará datos relacionados con variables como temperatura, humedad, ruido, CO₂, PM2.5 o PM10.

A partir de estas mediciones, la aplicación deberá procesar la información y generar resultados estadísticos o alertas ambientales.

El problema deberá resolverse utilizando el modelo MPI, considerando que los procesos pueden ejecutarse en diferentes computadoras dentro de un clúster.

DESCRIPCIÓN GENERAL
La aplicación deberá contar con una versión secuencial y una versión paralela basada en MPI.

La versión secuencial servirá como referencia para comparar el rendimiento.

La versión MPI deberá distribuir el trabajo entre varios procesos. Cada proceso tendrá su propia memoria local y deberá comunicarse con los demás procesos mediante paso de mensajes.

El estudiante deberá proponer la estrategia de paralelización más adecuada para el problema, justificando cómo se distribuyen los datos, cómo se comunican los procesos y cómo se consolidan los resultados.

REQUERIMIENTOS FUNCIONALES
La aplicación debe permitir:

Simular varias estaciones ambientales.

Generar mediciones durante varios ciclos de ejecución.

Procesar mediciones ambientales.

Calcular estadísticas locales y globales.

Detectar valores que superen umbrales definidos.

Consolidar los resultados en un proceso principal.

Comparar el rendimiento entre la versión secuencial y la versión paralela.

Cada medición debe incluir, como mínimo:

Identificador de la estación.

Zona o ubicación simulada.

Variable ambiental medida.

Valor generado.

Ciclo de simulación.

Proceso MPI que generó o procesó la medición.

REQUERIMIENTOS DE DISEÑO
El sistema debe ser desarrollado aplicando programación orientada a objetos.

Se deberán definir las clases necesarias para representar el problema. Como referencia, se pueden considerar clases como:

Estación ambiental.

Medición.

Controlador o coordinador.

Analizador de datos.

Alerta ambiental.

No es obligatorio utilizar exactamente estos nombres. El estudiante deberá justificar el diseño propuesto.

IMPLEMENTACIÓN CON MPI
La solución paralela deberá implementarse utilizando Python y mpi4py.

El programa deberá ejecutarse bajo el modelo SPMD, donde el mismo programa es ejecutado por varios procesos MPI.

El estudiante deberá identificar claramente:

Proceso principal o coordinador.

Procesos trabajadores.

Datos asignados a cada proceso.

Forma de comunicación entre procesos.

Forma de consolidación de resultados.

La implementación deberá utilizar comunicación MPI de forma explícita.

Se deberá incluir al menos:

Una operación de comunicación punto a punto.

Una operación de comunicación colectiva.

El estudiante deberá seleccionar las operaciones necesarias según su diseño y explicar por qué las utilizó.

EJECUCIÓN EN CLÚSTER
La práctica debe ejecutarse en un clúster de computadoras.

El clúster puede estar formado por:

Computadoras físicas conectadas en red.

Máquinas virtuales conectadas en red.

La ejecución deberá realizarse utilizando comandos MPI, por ejemplo:

mpiexec -n 4 python practica_mpi.py

o, en el caso de varios nodos:

mpiexec -n 4 -hostfile hosts.txt python practica_mpi.py

El estudiante deberá documentar la configuración utilizada para el clúster.

PRUEBAS MÍNIMAS
Se deberán realizar pruebas con diferentes números de procesos MPI.

Como mínimo:

1 proceso.

2 procesos.

4 procesos.

Si el clúster lo permite, se recomienda probar con más procesos.

También se deberán realizar pruebas variando el tamaño del problema, por ejemplo:

Número de estaciones.

Número de ciclos.

Cantidad de mediciones generadas.

Cantidad de variables ambientales procesadas.

Cada estudiante o grupo deberá definir los tamaños de prueba y justificar su elección.

MÉTRICAS DE RENDIMIENTO
Se deberán registrar y analizar, como mínimo:

Tiempo de ejecución secuencial.

Tiempo de ejecución paralelo.

Número de procesos utilizados.

Aceleramiento.

Cantidad de datos procesados.

Las fórmulas mínimas a utilizar son:

S = Ts / Tp

Donde:

S es el aceleramiento.

Ts es el tiempo secuencial.

Tp es el tiempo paralelo.

ENTREGABLES
Se deberá entregar:

Código fuente de la aplicación.

Archivo README con instrucciones de instalación y ejecución.

Evidencia de ejecución en el clúster.

Archivo de configuración de nodos o explicación equivalente.

Tabla de resultados experimentales.

Informe técnico en PDF.

GUÍA DE EVALUACIÓN
Criterio	Puntos
Planteamiento y diseño de la solución	0.6
Implementación secuencial	0.4
Implementación paralela con MPI	1.0
Uso adecuado de comunicación punto a punto	0.5
Uso adecuado de comunicación colectiva	0.5
Ejecución en clúster de computadoras	0.7
Distribución del trabajo y consolidación de resultados	0.5
Medición de rendimiento, aceleramiento y eficiencia	0.5
Informe técnico y análisis comparativo	0.3
Total	5.0
OBSERVACIONES
La práctica no debe limitarse a ejecutar varios procesos en una sola computadora. Se debe evidenciar la ejecución en un entorno tipo clúster.

No se debe presentar una solución donde todos los procesos realicen exactamente el mismo trabajo sin dividir datos o tareas.

El estudiante debe proponer y justificar su propia estrategia de distribución del trabajo.

El uso de MPI debe ser claro en el código y en el informe.

La evaluación considerará tanto el funcionamiento de la aplicación como el análisis realizado sobre el rendimiento paralelo.

Se valorará positivamente que se documenten problemas reales encontrados durante la configuración del clúster, tales como conexión SSH, instalación de MPI, configuración de nodos, permisos, diferencias entre sistemas o errores de comunicación.