# Volúmenes de Docker: teoría y práctica con PostgreSQL

## 1. Interactuar con el contenedor: volúmenes y puertos

Un contenedor está aislado y tiene su propio sistema de archivos. A veces necesitamos que los datos sobrevivan a la eliminación del contenedor o que un servicio sea accesible desde fuera. Para lo primero usamos **volúmenes o bind mounts**; para lo segundo, **publicación de puertos**. Son mecanismos independientes: un volumen no publica un puerto y un puerto no guarda datos.

Por ejemplo, `-p 5433:5432` publica el puerto 5432 del contenedor en el puerto 5433 del host. En cambio, `-v postgres_data:/var/lib/postgresql` monta almacenamiento persistente. El ejercicio de este documento funciona sin publicar ningún puerto, porque ejecutamos `psql` dentro del contenedor.

## 2. Capa de escritura y persistencia

Un contenedor tiene una **capa de escritura** sobre las capas de solo lectura de la imagen. Si el proceso escribe en una ruta que no tiene ningún montaje, los cambios van a esa capa:

```text
┌──────────────────────────────────┐
│ Capa de escritura del contenedor │  ← se elimina con el contenedor
├──────────────────────────────────┤
│ Capas de la imagen               │  ← son de solo lectura
└──────────────────────────────────┘
```

Detener o reiniciar el mismo contenedor conserva su capa de escritura; **eliminarlo la elimina**. Si los archivos de una base de datos están solo ahí, se pierden al eliminar o recrear el contenedor. Los montajes permiten guardar datos fuera de esa capa.

### Bind mount

Un **bind mount** conecta una ruta que eliges en tu máquina con una ruta dentro del contenedor. Es útil para código, DAGs o archivos que quieres editar desde el host.

```bash
mkdir -p dags
docker run -v "$(pwd)/dags:/opt/airflow/dags" apache/airflow:3.3.1-python3.14
```

La carpeta `dags` del proyecto se ve dentro del contenedor en `/opt/airflow/dags`. Los cambios que hagas en ella son visibles desde el contenedor sin reconstruir la imagen. Si Airflow está ejecutando su scheduler, este detectará los DAGs según su intervalo de procesamiento; no necesariamente al instante.

### Volumen con nombre

Un **volumen con nombre** es almacenamiento gestionado por Docker. Le damos un nombre y lo montamos en una ruta del contenedor:

```bash
docker run -v postgres_data:/var/lib/postgresql \
  -e POSTGRES_PASSWORD=admin postgres:18-alpine
```

Aquí `postgres_data` es el nombre del volumen y `/var/lib/postgresql` es la ruta de montaje en el contenedor. Si el volumen no existe, Docker lo crea. En PostgreSQL 18, esa ruta contiene el directorio de datos predeterminado de la imagen. La contraseña del ejemplo es solo para una práctica local.

Los datos del volumen sobreviven a la eliminación del contenedor y otro contenedor compatible puede volver a montarlos. En Linux, Docker suele guardarlos bajo `/var/lib/docker/volumes/`; en macOS con Docker Desktop, se almacenan dentro de la máquina virtual Linux de Docker, no directamente en esa ruta del Mac.

### Diferencias clave

| Aspecto | Bind mount | Volumen con nombre |
|---|---|---|
| ¿Quién elige la ubicación? | Tú eliges una ruta del host | Docker gestiona el almacenamiento; tú eliges el nombre |
| ¿Es fácil editarlo desde el host? | Sí, como una carpeta normal | No está pensado para editarlo directamente |
| ¿Sobrevive a `docker rm`? | Sí, la carpeta permanece | Sí, el volumen permanece |
| ¿Cómo se traslada? | Copiando la carpeta y adaptando la ruta | Hay que respaldar y restaurar sus datos; no se traslada automáticamente |
| Uso típico | Código, DAGs y configuración editable | Bases de datos y otros datos persistentes |

`docker rm -v` elimina los **volúmenes anónimos** asociados al contenedor, pero no los volúmenes con nombre. En cambio, `docker compose down -v` elimina los volúmenes con nombre declarados por ese proyecto de Compose y sus volúmenes anónimos. No ejecutes comandos de eliminación de volúmenes sin comprobar antes qué datos contienen.

### ¿Cuál usar?

| Qué guardas | Opción habitual |
|---|---|
| Datos de una base de datos | Volumen con nombre |
| Código, DAGs o notebooks | Bind mount |
| Logs que quieres consultar desde tu editor | Bind mount |
| Datos temporales que no necesitas conservar | Capa de escritura del contenedor |

## 3. Práctica: conservar datos de PostgreSQL

En esta práctica creamos una tabla, eliminamos su contenedor y la recuperamos desde otro. Necesitas Docker en marcha y la imagen `postgres:18-alpine`, que Docker descargará si hace falta.

> **Antes de empezar:** los comandos usan el volumen `postgres_data` y el nombre de contenedor `postgres-prueba`. Si ya existen, podrían contener datos o provocar un conflicto de nombres. Compruébalos primero con `docker volume ls` y `docker ps -a`; para una práctica aislada puedes elegir otro nombre de volumen y usarlo de forma consistente en todos los pasos.

### Paso 1. Arrancar PostgreSQL

```bash
docker run -v postgres_data:/var/lib/postgresql \
  -e POSTGRES_PASSWORD=admin postgres:18-alpine
```

- `-v` monta el volumen con nombre en la ruta de PostgreSQL.
- `-e` define una variable de entorno para el contenedor.
- `POSTGRES_PASSWORD` establece la contraseña del usuario `postgres` durante la primera inicialización de un directorio de datos vacío. Cambiarla después no cambia la contraseña guardada en una base ya inicializada.
- Como no usamos `-d`, el proceso y sus logs quedan en primer plano. Espera al mensaje `database system is ready to accept connections` y abre otra terminal para continuar.

Si aparece el error de que falta la contraseña, comprueba que la variable se llama `POSTGRES_PASSWORD`: escribir `POTGRES_PASSWORD` no configura PostgreSQL.

### Paso 2. Identificar el contenedor y entrar en PostgreSQL

En la otra terminal:

```bash
docker ps
```

Busca la imagen `postgres:18-alpine` y anota su nombre en la columna `NAMES`. Sustituye `NOMBRE` por ese valor:

```bash
docker exec -it NOMBRE psql -U postgres -d postgres
```

`docker exec -it` ejecuta un comando interactivo dentro del contenedor; `psql` conecta con la base `postgres` como usuario `postgres`.

### Paso 3. Crear y consultar una tabla

En el prompt de `psql`, ejecuta:

```sql
CREATE TABLE prueba_volumen (mensaje TEXT);
INSERT INTO prueba_volumen VALUES ('Estos datos sobreviven');
SELECT * FROM prueba_volumen;
```

La consulta debe mostrar una fila con `Estos datos sobreviven`. Sal de `psql` con:

```text
\q
```

### Paso 4. Comprobar el montaje y eliminar el contenedor

Antes de eliminar nada, verifica que `NOMBRE` corresponde al contenedor correcto y que utiliza el volumen esperado:

```bash
docker inspect NOMBRE --format '{{range .Mounts}}{{.Name}} -> {{.Destination}}{{println}}{{end}}'
```

Debe aparecer `postgres_data -> /var/lib/postgresql`. Entonces detén y elimina **solo el contenedor**:

```bash
docker stop NOMBRE
docker rm NOMBRE
docker volume ls
```

El volumen `postgres_data` debe seguir en la lista. La terminal que mostraba los logs del contenedor volverá al prompt cuando se detenga.

### Paso 5. Crear otro contenedor y recuperar la fila

```bash
docker run -d --name postgres-prueba \
  -v postgres_data:/var/lib/postgresql \
  -e POSTGRES_PASSWORD=admin \
  postgres:18-alpine
```

`-d` lo deja funcionando en segundo plano y `--name` le asigna un nombre. Montamos el mismo volumen y usamos la misma versión mayor de PostgreSQL. Cuando haya arrancado, consulta la tabla:

```bash
docker exec -it postgres-prueba psql -U postgres -d postgres \
  -c "SELECT * FROM prueba_volumen;"
```

La fila sigue ahí: los archivos de la base se conservaron en el volumen, aunque el contenedor original ya no exista. Si PostgreSQL aún está arrancando, espera unos segundos y vuelve a probar; si falla de nuevo, consulta `docker logs postgres-prueba`.

## 4. Comandos y precauciones

```bash
docker volume ls                    # Lista los volúmenes
docker volume inspect postgres_data  # Muestra sus metadatos y punto de montaje
docker ps -a --filter volume=postgres_data  # Busca contenedores que lo montan
```

Para borrar el volumen, primero hay que eliminar los contenedores que lo utilizan. **El siguiente comando borra los datos del volumen:**

```bash
docker volume rm postgres_data
```

Un volumen no sustituye a una copia de seguridad. Además, los archivos de PostgreSQL no son directamente compatibles entre versiones mayores: por ejemplo, no basta con montar datos de PostgreSQL 15 en una imagen PostgreSQL 18. Es necesaria una migración, como una copia lógica o `pg_upgrade`. Borrar el volumen permite empezar desde cero, pero destruye los datos; no es una migración.
