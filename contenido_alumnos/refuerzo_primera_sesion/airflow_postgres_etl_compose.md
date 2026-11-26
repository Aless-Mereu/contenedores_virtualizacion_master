# Airflow, PostgreSQL y un ETL con Docker Compose

En esta práctica desplegamos **tres servicios** en un mismo Compose. Airflow ejecutará un DAG que pide al servicio ETL que transforme unos datos y los guarde en PostgreSQL.

```text
Tu navegador ──> Airflow ── petición HTTP ──> ETL ── SQL ──> PostgreSQL
                      │                                       ▲
                      └────── metadatos de Airflow ───────────┘
```

PostgreSQL tendrá dos bases independientes: `airflow` para los metadatos de Airflow y `datos` para los resultados del ETL. El servicio ETL tendrá su propia imagen, construida a partir de un Dockerfile.

> Es un ejemplo local de aprendizaje: utiliza contraseñas sencillas, el servidor de desarrollo de Flask y Airflow en modo `standalone`. No lo uses como despliegue de producción.

## 1. Preparar las carpetas

Necesitas Docker Desktop en marcha y el comando `docker compose`. Crea una carpeta nueva para no mezclar esta práctica con las anteriores:

```bash
mkdir -p ~/practica-airflow-etl/{dags,etl,postgres-init}
cd ~/practica-airflow-etl
```

Al terminar de crear los archivos de los siguientes pasos, la estructura será:

```text
practica-airflow-etl/
├── docker-compose.yaml
├── dags/
│   └── dag_etl.py
├── etl/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── app.py
└── postgres-init/
    └── 01-crear-base-datos.sql
```

## 2. Crear la segunda base de datos

En `postgres-init/01-crear-base-datos.sql`, escribe:

```sql
CREATE DATABASE datos;
```

La imagen de PostgreSQL creará la base `airflow` mediante una variable de entorno. Este archivo creará además `datos` durante la **primera inicialización de un volumen vacío**. Si reutilizas un volumen ya inicializado, los scripts de esta carpeta no se ejecutan de nuevo.

## 3. Crear el servicio ETL

### Dependencias

En `etl/requirements.txt`:

```text
Flask==3.1.1
psycopg[binary]==3.2.9
```

Flask expondrá una pequeña API interna y `psycopg` permitirá que Python se conecte a PostgreSQL.

### Código Python

En `etl/app.py`:

```python
import os

import psycopg
from flask import Flask, jsonify

app = Flask(__name__)


def extraer():
    return [
        {"producto": " teclado ", "precio": 20.0},
        {"producto": " raton ", "precio": 10.0},
        {"producto": " pantalla ", "precio": 100.0},
    ]


def transformar(productos):
    return [
        (producto["producto"].strip().upper(), round(producto["precio"] * 1.21, 2))
        for producto in productos
    ]


def cargar(productos):
    with psycopg.connect(
        host=os.environ["DB_HOST"],
        dbname=os.environ["DB_NAME"],
        user=os.environ["DB_USER"],
        password=os.environ["DB_PASSWORD"],
    ) as conexion:
        with conexion.cursor() as cursor:
            cursor.execute(
                """
                CREATE TABLE IF NOT EXISTS productos (
                    id INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                    nombre TEXT NOT NULL,
                    precio_con_iva NUMERIC(10, 2) NOT NULL
                )
                """
            )
            cursor.executemany(
                "INSERT INTO productos (nombre, precio_con_iva) VALUES (%s, %s)",
                productos,
            )


@app.get("/salud")
def salud():
    return {"estado": "ok"}


@app.post("/ejecutar")
def ejecutar():
    productos = transformar(extraer())
    cargar(productos)
    return jsonify({"filas_insertadas": len(productos)})


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000)
```

Las tres fases son:

1. **Extraer**: obtenemos datos de ejemplo definidos en el código.
2. **Transformar**: quitamos espacios, ponemos el nombre en mayúsculas y añadimos un 21 % de IVA.
3. **Cargar**: creamos la tabla si no existe e insertamos los resultados en PostgreSQL.

La ruta `POST /ejecutar` activa el proceso. Cada llamada inserta tres filas nuevas: para esta práctica **no hemos implementado deduplicación**. `GET /salud` permite comprobar que la API está escuchando; no verifica la conexión a la base.

### Dockerfile

En `etl/Dockerfile`:

```dockerfile
FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app.py .

CMD ["python", "app.py"]
```

El Dockerfile describe cómo construir la imagen: parte de Python, instala las dependencias, copia el código y define qué ejecutar al arrancar. La **función de transformación está en `app.py`**; el Dockerfile la empaqueta junto con su entorno.

## 4. Crear el DAG

En `dags/dag_etl.py`:

```python
from datetime import datetime
from urllib.request import Request, urlopen

from airflow.sdk import dag, task


@dag(
    dag_id="ejecutar_etl",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
)
def ejecutar_etl():
    @task
    def lanzar_transformacion():
        peticion = Request("http://etl:5000/ejecutar", data=b"", method="POST")
        with urlopen(peticion, timeout=30) as respuesta:
            print(respuesta.read().decode("utf-8"))

    lanzar_transformacion()


ejecutar_etl()
```

El DAG no ejecuta directamente el archivo Python del otro contenedor: envía una petición HTTP a `etl:5000`. Compose proporciona el nombre `etl` en la red compartida para que Airflow encuentre ese servicio. Lo lanzaremos manualmente porque `schedule=None`.

## 5. Crear Docker Compose

En `docker-compose.yaml`, en la raíz de la práctica:

```yaml
services:
  postgres:
    image: postgres:18-alpine
    environment:
      POSTGRES_USER: alumno
      POSTGRES_PASSWORD: alumno
      POSTGRES_DB: airflow
    volumes:
      - postgres_data:/var/lib/postgresql
      - ./postgres-init:/docker-entrypoint-initdb.d:ro
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -h 127.0.0.1 -U alumno -d airflow"]
      interval: 5s
      timeout: 5s
      retries: 10
      start_period: 10s

  etl:
    build: ./etl
    environment:
      DB_HOST: postgres
      DB_NAME: datos
      DB_USER: alumno
      DB_PASSWORD: alumno
    depends_on:
      postgres:
        condition: service_healthy
    healthcheck:
      test: ["CMD", "python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:5000/salud', timeout=2)"]
      interval: 5s
      timeout: 3s
      retries: 10
      start_period: 10s

  airflow:
    image: apache/airflow:3.3.1-python3.14
    command: standalone
    environment:
      AIRFLOW__CORE__EXECUTOR: LocalExecutor
      AIRFLOW__CORE__LOAD_EXAMPLES: "false"
      AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://alumno:alumno@postgres:5432/airflow
    ports:
      - "127.0.0.1:8082:8080"
    volumes:
      - ./dags:/opt/airflow/dags:ro
    depends_on:
      postgres:
        condition: service_healthy
      etl:
        condition: service_healthy

volumes:
  postgres_data:
```

### Qué está pasando

| Elemento | Función |
|---|---|
| `postgres` | Guarda las bases `airflow` y `datos`. |
| `postgres_data` | Volumen con nombre donde persisten los archivos de PostgreSQL. |
| `./postgres-init` | Bind mount de los scripts que se ejecutan al inicializar una base vacía. |
| `etl` y `build: ./etl` | Compose construye la imagen usando el Dockerfile de esa carpeta. |
| `airflow` | Arranca Airflow y conecta sus metadatos a la base `airflow`. |
| `./dags:/opt/airflow/dags:ro` | Airflow lee los DAGs de tu carpeta local sin poder modificarlos. |
| `127.0.0.1:8082:8080` | Publica la interfaz de Airflow solo en tu equipo, en el puerto 8082. |
| `depends_on` y `healthcheck` | Esperan a que PostgreSQL y la API ETL respondan durante el arranque. |

Compose crea una red para el proyecto. Por eso `postgres` y `etl` funcionan como nombres de host **entre servicios**, sin publicar sus puertos en el Mac. La comprobación de salud ordena el arranque, pero no garantiza que los servicios sigan disponibles para siempre.

## 6. Validar y arrancar

Desde la raíz `~/practica-airflow-etl`:

```bash
docker compose config -q
```

Si no aparece ningún mensaje, Compose acepta la configuración. Después:

```bash
docker compose up -d --build
docker compose ps
```

`--build` construye la imagen del ETL; `-d` deja los servicios en segundo plano. La primera descarga y el arranque de Airflow pueden tardar varios minutos. Consulta los logs:

```bash
docker compose logs airflow
```

Cuando Airflow esté listo, abre [http://localhost:8082](http://localhost:8082). El usuario es `admin` y la contraseña se genera automáticamente; busca el mensaje correspondiente en los logs o consulta el archivo dentro del contenedor:

```bash
docker compose exec airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated
```

No compartas la contraseña. Si el puerto 8082 está ocupado, cambia el puerto de la izquierda en Compose y accede al nuevo puerto.

## 7. Ejecutar y comprobar el ETL

1. En la interfaz de Airflow, espera a que aparezca el DAG `ejecutar_etl` y ábrelo.
2. Lanza una ejecución manual y espera a que la tarea `lanzar_transformacion` termine correctamente.
3. Abre sus logs: deberías ver una respuesta JSON con `filas_insertadas: 3`.
4. Comprueba los datos desde la terminal:

```bash
docker compose exec postgres psql -U alumno -d datos \
  -c "SELECT id, nombre, precio_con_iva FROM productos ORDER BY id;"
```

Después de la primera ejecución deberían aparecer `TECLADO`, `RATON` y `PANTALLA`, con precios `24.20`, `12.10` y `121.00`. Cada ejecución adicional añade otras tres filas.

## 8. Modificar el código

- **DAG**: al guardar un cambio en `dags/dag_etl.py`, el bind mount lo hace visible al contenedor. Espera a que Airflow lo procese y lanza una ejecución nueva.
- **ETL**: `app.py` se copia a la imagen durante la construcción. Si modificas ese archivo o las dependencias, reconstruye y recrea el servicio:

```bash
docker compose up -d --build etl
```

Después vuelve a lanzar el DAG. Editar el archivo del host no cambia automáticamente el código ya copiado en la imagen del ETL.

## 9. Diagnóstico y limpieza

Si algo falla, revisa `docker compose ps` y los logs del servicio correspondiente:

```bash
docker compose logs postgres
docker compose logs etl
docker compose logs airflow
```

Si el DAG falla, consulta también los logs de su tarea en Airflow. Si aparece `database "datos" does not exist`, comprueba si PostgreSQL usó un volumen inicializado anteriormente: los scripts de `postgres-init` solo se ejecutan al crear una instancia nueva. **No borres un volumen con datos que necesites**; crea la base manualmente o usa un proyecto y volumen nuevos para la práctica.

Para detener y eliminar los contenedores y la red, conservando el volumen de PostgreSQL:

```bash
docker compose down
```

Los datos de las dos bases permanecen en `postgres_data`. Los archivos DAG y el código ETL permanecen en tu equipo. Los logs y archivos internos de Airflow que no se hayan montado no sobreviven a la eliminación del contenedor. Para levantar de nuevo el proyecto, ejecuta `docker compose up -d`.

`docker compose down -v` también elimina el volumen declarado por este proyecto y **borra las dos bases de datos**. Úsalo solo cuando hayas decidido descartar todos esos datos. Un volumen no sustituye a una copia de seguridad.
