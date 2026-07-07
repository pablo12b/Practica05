# Práctica 05 — Sistema de Monitoreo Ambiental Urbano con MPI

Simulación paralela de estaciones ambientales urbanas usando el modelo de paso
de mensajes (MPI / `mpi4py`) bajo el paradigma **SPMD**. Incluye una versión
secuencial de referencia y un benchmark que calcula aceleramiento y eficiencia.

## Estructura

| Archivo | Descripción |
|---|---|
| `modelo.py` | Modelo de dominio (POO): `Medicion`, `AlertaAmbiental`, `EstacionAmbiental`, `AnalizadorDatos`. Compartido por ambas versiones. |
| `simulador_secuencial.py` | Versión secuencial (referencia `Ts`). |
| `simulador_mpi.py` | Versión paralela MPI (SPMD). |
| `benchmark.py` | Ejecuta ambas versiones y calcula `S = Ts/Tp` y `E = S/p`. |
| `cluster/install-node.sh` | Aprovisiona un nodo (userland, sin root). |
| `cluster/hosts.txt` | Hostfile de Open MPI (editar con las IPs). |
| `cluster/sync.sh` | Copia el código a los VPS vía rsync/SSH. |
| `cluster/run.sh` | Lanza la simulación en el clúster. |

## Diseño de la solución paralela

- **Coordinador (rank 0):** crea las estaciones, reparte el trabajo y consolida
  resultados.
- **Trabajadores (rank > 0):** generan y procesan solo las estaciones que les
  tocan. El trabajo se **divide**, no se duplica.

**Estrategia de distribución:** las estaciones se reparten en bloques
~equitativos. Cada proceso ejecuta la carga pesada (`AnalizadorDatos`) solo
sobre su subconjunto, por lo que el tiempo de cómputo se divide entre los
procesos.

**Comunicación empleada** (y por qué):

| Operación | Tipo | Uso |
|---|---|---|
| `scatter` | Colectiva | El coordinador reparte las estaciones a cada proceso. |
| `send` / `recv` | Punto a punto | Cada trabajador envía sus alertas al coordinador. |
| `reduce` (SUM) | Colectiva | Suma el total de mediciones de todos los procesos. |
| `gather` | Colectiva | Recolecta en qué host corrió cada rank (evidencia de clúster). |

## Ejecución local (una sola máquina)

Entorno local ya preparado en `.venv` (Python free-threaded 3.14 + mpi4py sobre
Open MPI del sistema):

```bash
# Secuencial
.venv/bin/python simulador_secuencial.py --estaciones 12 --ciclos 5

# MPI con 4 procesos
mpiexec -n 4 .venv/bin/python simulador_mpi.py --estaciones 12 --ciclos 5

# Benchmark completo (1, 2 y 4 procesos)
.venv/bin/python benchmark.py --estaciones 12 --ciclos 5 --procesos 1 2 4
```

## Ejecución en clúster de máquinas virtuales (método usado)

El clúster se forma con **3 VMs Ubuntu (libvirt/KVM)** conectadas en la red
`192.168.122.0/24`. Un solo script lo gestiona todo:

```bash
./cluster/vms.sh create 3      # crea y aprovisiona nodo1..nodo3 (MPI, SSH, código)
./cluster/vms.sh status        # estado e IPs
./cluster/vms.sh sync          # re-sincroniza el código
./cluster/vms.sh run 6 --estaciones 12 --ciclos 5    # ejecución en clúster
./cluster/vms.sh bench         # benchmark completo
./cluster/vms.sh ssh 1         # entrar a nodo1
./cluster/vms.sh destroy       # eliminar las VMs
```

Cada nodo: Ubuntu 24.04, 2 vCPU, usuario `mpi`, Open MPI + mpi4py del repo
oficial, SSH sin contraseña entre nodos (llave compartida). El hostfile con las
IPs se genera automáticamente en `cluster/.vmstate/hosts.vms.txt` y se copia al
nodo lanzador (`nodo1`) como `hosts.vms.txt`.

## Alternativa: clúster con VPS remotos (documentado, no usado)

El clúster se monta **en espacio de usuario** con `micromamba`: no se instala
nada como root ni se toca el Python del sistema de los VPS de producción. Todo
queda en `~/micromamba` y se elimina con `rm -rf ~/micromamba ~/.local/bin/micromamba`.

### 1. SSH sin contraseña

Desde el host, hacia cada VPS (necesario para que Open MPI lance procesos remotos):

```bash
ssh-keygen -t ed25519            # si no tienes llave
ssh-copy-id root@<IP_VPS_1>
ssh-copy-id root@<IP_VPS_2>
ssh-copy-id root@<IP_VPS_3>
```

### 2. Aprovisionar cada nodo (las 4 máquinas)

Copia y ejecuta `cluster/install-node.sh` en el host **y** en cada VPS:

```bash
# En el host
bash cluster/install-node.sh

# En cada VPS
scp cluster/install-node.sh root@<IP_VPS>:~/
ssh root@<IP_VPS> 'bash install-node.sh'
```

### 3. Configurar el hostfile

Edita `cluster/hosts.txt` con las IPs de tus VPS y sus vCPU:

```
<IP_VPS_1> slots=2
<IP_VPS_2> slots=2
<IP_VPS_3> slots=2
```

### 4. Sincronizar el código a los VPS

```bash
SSH_USER=root ./cluster/sync.sh
```

### 5. Lanzar desde el host

```bash
# 6 procesos repartidos entre los 3 VPS (2 por nodo)
./cluster/run.sh 6 --estaciones 24 --ciclos 5

# Si hay que fijar la interfaz de red (ver problemas abajo):
IFACE=eth0 ./cluster/run.sh 6 --estaciones 24 --ciclos 5
```

### 6. Benchmark en el clúster

```bash
ENV=$HOME/micromamba/envs/weather
$ENV/bin/python benchmark.py \
    --estaciones 24 --ciclos 5 --procesos 1 2 4 6 \
    --python $ENV/bin/python \
    --mpiexec $ENV/bin/mpiexec \
    --hostfile cluster/hosts.txt
```

## Métricas

- `Ts` — tiempo secuencial · `Tp` — tiempo paralelo · `p` — nº de procesos.
- **Aceleramiento:** `S = Ts / Tp`
- **Eficiencia:** `E = S / p`

Los resultados se guardan en `resultados.csv`.

## Pruebas mínimas sugeridas

- Nº de procesos: **1, 2, 4** (y 6 si el clúster lo permite).
- Variar tamaño del problema: `--estaciones` (12 / 24 / 48) y `--ciclos`.

## Problemas reales de configuración (y solución)

- **`unsupported PMI version PMIx`** al correr con `mpiexec`: el `mpi4py` de pip
  trae MPICH embebido y choca con un lanzador Open MPI. Solución: usar un único
  runtime MPI consistente (aquí, Open MPI de conda-forge en todos los nodos), o
  recompilar `mpi4py` desde fuente contra ese MPI (`MPICC=mpicc uv pip install
  --no-binary mpi4py mpi4py`).
- **Se cuelga al iniciar en VPS con IP pública:** Open MPI puede elegir una
  interfaz equivocada (p. ej. `docker0`). Fija la interfaz con
  `IFACE=eth0 ./cluster/run.sh ...`.
- **Firewall de Contabo:** Open MPI usa TCP en puertos dinámicos entre nodos. Si
  el tráfico está filtrado, abre los puertos entre las IPs de los VPS (o usa la
  red privada de Contabo si está disponible) y fija la interfaz con `IFACE`.
- **Rutas distintas entre nodos:** el entorno y el código deben estar en la
  **misma ruta** en todos los nodos (`~/micromamba/envs/weather` y `~/Practica05`).
  `install-node.sh` y `sync.sh` lo garantizan si el usuario SSH es el mismo.
- **`orted: command not found`:** Open MPI no encuentra su daemon en el nodo
  remoto. `run.sh` lo resuelve pasando `--prefix` con la ruta del entorno.
- **Un nodo autentica por contraseña (no por llave):** Open MPI necesita SSH no
  interactivo. Sin modificar el servidor, el host alimenta la contraseña con
  `sshpass` (instalar solo en el host). Pasa la clave por la variable `SSHPASS`
  (no aparece en `ps`); los nodos con llave la ignoran:
  ```bash
  read -s -p 'clave vps1: ' SSHPASS; export SSHPASS   # no queda en el historial
  ./cluster/sync.sh
  SSHPASS="$SSHPASS" ./cluster/run.sh 6 --estaciones 24 --ciclos 5
  ```
- **Lanzador detrás de NAT:** si la máquina que ejecuta `mpiexec` está tras un
  router doméstico, los nodos remotos no pueden abrir conexiones TCP de vuelta
  y el arranque se cuelga. Fue el motivo por el que se descartó el clúster de
  VPS públicos lanzado desde la PC local y se optó por VMs en red local.
- **UFW del host bloqueaba el DHCP de las VMs:** las VMs no obtenían IP porque
  UFW (política INPUT drop) descartaba los paquetes UDP/67 hacia el dnsmasq de
  libvirt. Solución: `sudo ufw allow in on virbr0`.
- **cloud-init sin red en el primer arranque:** al no tener DHCP, cloud-init no
  instaló los paquetes y dejó `/home/mpi` con dueño root. `vms.sh create` ahora
  corrige permisos e instala Open MPI por SSH como paso post-arranque.
- **`mpirun` como root:** Open MPI se niega a correr como root; se usa el
  usuario sin privilegios `mpi` en todas las VMs.
