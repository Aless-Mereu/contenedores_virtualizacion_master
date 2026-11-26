# Airflow y DAGs con bind mount

En esta práctica arrancamos Airflow en un contenedor, montamos una carpeta de nuestro equipo con un DAG y comprobamos cómo se reflejan los cambios sin reconstruir la imagen ni recrear el contenedor.

## 1. Qué vamos a montar

```text
Tu equipo                              Contenedor
carpeta dags/  ───── bind mount ─────> /opt/airflow/dags/
  ejemplo_bindmount.py                   ejemplo_bindmount.py
```

Un **bind mount** hace visible una carpeta del host dentro del contenedor. No es una copia independiente: el archivo que editas en tu equipo se ve desde la ruta montada en el contenedor.

Usaremos Airflow en modo `standalone`, que inicia los componentes necesarios y utiliza SQLite. Es adecuado para experimentar, **no para producción**. Los metadatos de Airflow, su historial y sus logs quedarán dentro del contenedor; solo la carpeta de DAGs estará montada en el host.

## 2. Preparar la carpeta

Necesitas Docker en marcha y espacio para descargar la imagen de Airflow. En una terminal, crea una carpeta para la práctica:

```bash
mkdir -p ~/practica-airflow-bindmount/dags
cd ~/practica-airflow-bindmount
```

La estructura inicial será:

```text
practica-airflow-bindmount/
└── dags/
```

Los comandos siguientes suponen que la terminal sigue situada en `~/practica-airflow-bindmount`. Si usas otra ubicación, entra en ella antes de arrancar el contenedor.

## 3. Crear un DAG

Dentro de la carpeta `dags`, crea el archivo `ejemplo_bindmount.py` con este contenido:

```python
from datetime import datetime

from airflow.sdk import dag, task


@dag(
    dag_id="ejemplo_bindmount",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
)
def ejemplo_bindmount():
    @task
    def saludar():
        print("Hola desde la primera version del DAG")

    saludar()


ejemplo_bindmount()
```

- `@dag` define el DAG y `@task` define una tarea Python.
- `schedule=None` indica que no se ejecutará de forma periódica: lo lanzaremos manualmente.
- `catchup=False` evita crear ejecuciones históricas si más adelante añadimos una programación.
- La última línea instancia el DAG para que Airflow pueda descubrirlo.

## 4. Arrancar el contenedor

Desde la carpeta `~/practica-airflow-bindmount`, ejecuta:

```bash
docker run -d \
  --name airflow-bindmount \
  -p 127.0.0.1:8081:8080 \
  -v "$(pwd)/dags:/opt/airflow/dags:ro" \
  -e AIRFLOW__CORE__LOAD_EXAMPLES=False \
  apache/airflow:3.3.1-python3.14 standalone
```

### Puertos y bind mount: dos conexiones distintas

En el comando anterior usamos dos mecanismos independientes:

- **`-v` conecta carpetas**: Airflow puede leer en `/opt/airflow/dags` los archivos que tienes en la carpeta `dags` de tu equipo.
- **`-p` conecta puertos**: tu navegador puede acceder a la interfaz de Airflow que se ejecuta en el contenedor.

Con `-p 127.0.0.1:8081:8080`, el recorrido es:

```text
Tu navegador                       Contenedor
localhost:8081  ───── Docker ─────> Airflow:8080
```

Al abrir `http://localhost:8081`, Docker dirige la conexión desde el puerto **8081 de tu equipo** al puerto **8080 del contenedor**, donde escucha Airflow. La dirección `127.0.0.1` limita la publicación al propio equipo.

```text
127.0.0.1 : 8081 : 8080
    │        │      └── puerto dentro del contenedor
    │        └───────── puerto de tu equipo
    └────────────────── solo accesible desde tu equipo
```

Elegimos `8081` para dejar libre el `8080` del equipo si otra aplicación lo necesita. Puedes elegir otro puerto libre, por ejemplo `8082:8080`, y abrir `http://localhost:8082`.

En resumen: el bind mount permite acceder a los **archivos** del DAG y el puerto permite acceder por **red** a la interfaz. Ninguno sustituye al otro.

La primera vez, Docker descargará la imagen. Si ya existe un contenedor llamado `airflow-bindmount`, elige otro nombre o elimina únicamente ese contenedor después de comprobar que ya no lo necesitas.

| Parte | Función |
|---|---|
| `-d` | Deja el contenedor en segundo plano. |
| `--name airflow-bindmount` | Le asigna un nombre para identificarlo. |
| `-p 127.0.0.1:8081:8080` | Publica el puerto 8080 del contenedor en el puerto 8081 de tu equipo, solo en localhost. |
| `-v origen:destino:ro` | Monta la carpeta local `dags` en `/opt/airflow/dags` dentro del contenedor. |
| `:ro` | Permite leer los DAGs desde el contenedor, pero no modificarlos desde él. Editamos los archivos en el host. |
| `AIRFLOW__CORE__LOAD_EXAMPLES=False` | Evita cargar los DAGs de ejemplo incluidos con Airflow. |
| `standalone` | Arranca Airflow en modo todo en uno para desarrollo. |

`$(pwd)` se sustituye por la ruta absoluta de la carpeta actual. Con `-v`, Docker puede crear una carpeta de origen inexistente; comprueba que estás en la carpeta de la práctica para no montar una carpeta vacía por error. Si el puerto 8081 está ocupado, cambia el primer puerto por otro libre, por ejemplo `8082:8080`.

## 5. Comprobar el arranque y abrir Airflow

```bash
docker ps
docker logs airflow-bindmount
```

El contenedor debe aparecer en ejecución. La primera inicialización puede tardar varios minutos; espera a ver `Airflow is ready` en los logs. Después abre [http://localhost:8081](http://localhost:8081).

En los logs de inicio busca la contraseña generada para el usuario `admin`. Si no la encuentras, consulta el archivo generado dentro del contenedor:

```bash
docker exec airflow-bindmount cat /opt/airflow/simple_auth_manager_passwords.json.generated
```

Es una credencial local de prueba: no la compartas ni uses este modo como despliegue de producción. En la interfaz, busca el DAG `ejemplo_bindmount`. Puede tardar un poco en aparecer mientras Airflow descubre y procesa el archivo.

## 6. Verificar el bind mount

Primero, confirma el contenido visto desde el contenedor:

```bash
docker exec airflow-bindmount cat /opt/airflow/dags/ejemplo_bindmount.py
```

Debe aparecer el código que escribiste en tu equipo. También puedes comprobar la configuración del montaje:

```bash
docker inspect airflow-bindmount --format '{{range .Mounts}}{{.Type}}: {{.Source}} -> {{.Destination}}{{println}}{{end}}'
```

Debes ver un montaje de tipo `bind`, desde tu carpeta local `dags` hacia `/opt/airflow/dags`.

## 7. Modificar el DAG y comprobar la sincronización

En tu editor, modifica el archivo **del host** `dags/ejemplo_bindmount.py`: cambia la línea de `print` por esta y guarda:

```python
        print("Hola desde la version actualizada del DAG")
```

Sin reiniciar nada, vuelve a ejecutar:

```bash
docker exec airflow-bindmount cat /opt/airflow/dags/ejemplo_bindmount.py
```

Deberías ver el mensaje actualizado. Esto demuestra que el **archivo** visible dentro del contenedor refleja el cambio del host. El bind mount no ejecuta ni actualiza por sí mismo el DAG: el procesador de DAGs de Airflow debe detectar y procesar el cambio, lo que puede tardar un tiempo.

Para comprobar también el comportamiento en Airflow:

1. En la interfaz, abre `ejemplo_bindmount` y espera a que se procese la versión nueva.
2. Lanza una **nueva ejecución manual** del DAG; las ejecuciones anteriores conservan sus logs.
3. Abre la tarea `saludar` de esa ejecución y consulta sus logs. Debe aparecer `Hola desde la version actualizada del DAG`.

Si todavía aparece el mensaje anterior, espera a que Airflow vuelva a procesar el archivo y lanza otra ejecución nueva. No es necesario reconstruir la imagen ni recrear el contenedor.

## 8. Problemas habituales

- **El puerto está ocupado:** cambia `127.0.0.1:8081:8080` por otro puerto local libre y usa ese puerto en el navegador.
- **El contenedor no arranca:** consulta `docker logs airflow-bindmount` y comprueba que Docker está en marcha. Si el DAG no se ve, revisa la carpeta actual y el origen del montaje.
- **El DAG no aparece:** comprueba que el archivo se ve con `docker exec`, que no tiene errores de Python y que Airflow ha terminado de arrancar. Revisa los errores de importación en la interfaz y los logs del contenedor.
- **El archivo cambia, pero la tarea muestra el mensaje anterior:** espera al siguiente procesamiento y crea una nueva ejecución; los logs de ejecuciones antiguas no cambian.
- **La carpeta o el archivo no se pueden leer:** comprueba permisos y, en Docker Desktop, que la carpeta del host esté compartida con Docker.

## 9. Detener y limpiar

Para detener el contenedor:

```bash
docker stop airflow-bindmount
```

Para volver a arrancar **ese mismo contenedor**, conservando sus metadatos mientras exista:

```bash
docker start airflow-bindmount
```

Cuando termines, puedes eliminar el contenedor:

```bash
docker rm -f airflow-bindmount
```

El archivo de `dags` permanece en tu equipo porque es un bind mount. En cambio, al eliminar el contenedor se pierden sus metadatos, historial, logs y credenciales generadas, ya que no los hemos montado de forma persistente. El comando anterior no elimina tu carpeta local de DAGs.
