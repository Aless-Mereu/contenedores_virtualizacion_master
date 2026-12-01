# Taller acumulativo: de un Deployment a un pipeline de telemetría

**Máster en Ingeniería de Datos · 170 minutos · Práctica individual guiada**

Los ejercicios usan una API de sensores para practicar Kubernetes con un ejemplo de ingeniería de datos. Empezarás desplegando la API y, en los bloques siguientes, añadirás PostgreSQL y una carga programada. La API genera el mismo conjunto de lecturas para una fecha UTC y un tamaño de lote dados. No hace falta construir imágenes ni depender de una API de terceros.

```text
Cliente local → port-forward → Service → Deployment API (2 réplicas)
                                             ↑ HTTP por DNS interno
                          CronJob → Job → extraer → CSV → cargar
                                                             ↓
                                                      Service PostgreSQL
                                                             ↓
                                                     PostgreSQL → PVC
```

**Cómo usar la guía:** después de explicar cada bloque de [teoría](./TEORIA_KUBERNETES.md), haz los ejercicios de la fila correspondiente. Ejecuta los pasos en tu clúster, compara la salida con el resultado esperado y conserva los YAML y los recursos para la siguiente pausa práctica. No hay entrega: las comprobaciones sirven para saber si has entendido el concepto antes de continuar.

| Minutos | Teoría | Pausa práctica |
|---|---|---|
| 0–10 | §2, §3 y §10: arquitectura, YAML y entorno | 0.1 Arrancar el clúster y crear un namespace |
| 10–30 | §4: Pod, ReplicaSet y Deployment | 1.1 Borrar un Pod y observar su reemplazo; 1.2 escalar a dos réplicas |
| 30–45 | §5: Service, selectores y DNS | 2.1 Acceder por DNS interno; 2.2 acceder desde el portátil |
| 45–65 | Repaso de §4–5: imágenes, Deployment y Service | 3. Construir y desplegar una imagen de Airflow con un DAG propio |
| 65–80 | §6: ConfigMap y Secret | 4.1 Verificar el token; 4.2 cambiar el tamaño del lote |
| 80–100 | §7: almacenamiento | 5.1 Guardar una fila; 5.2 reemplazar el Pod y volver a consultarla |
| 100–115 | §8: probes, requests y limits | 6.1 Configurar salud y recursos; 6.2 observar un Pod no disponible |
| 115–140 | §9.1: Jobs | 7.1 Ejecutar una carga manual; 7.2 repetirla y comprobar el recuento |
| 140–160 | §9.2–9.3: CronJobs y Airflow | 8.1 Observar una carga programada; 8.2 suspender la programación |
| 160–170 | §11 y cierre | Comparar el despliegue con Compose y limpiar el entorno |

**Preparación docente:** comprobar antes de clase que minikube, `kubectl` y el motor de contenedores están disponibles, que se pueden descargar `python:3.12-slim`, `postgres:16` y `busybox:1.37`, y que `kubectl get storageclass` muestra una clase por defecto. Los bloques de telemetría son acumulativos; el ejercicio 3 de Airflow es independiente. Los extras se pueden omitir si falta tiempo.

Para el ejercicio 3, conviene ejecutar `docker pull apache/airflow:3.1.0-python3.12` antes de clase. Si sólo dispones de 150 minutos, adelanta la descarga y la escritura del `Dockerfile` y del DAG; en clase conserva `docker build`, la carga en minikube y la verificación del Service.

## 0. Entorno: del portátil al clúster

### Ejercicio 0.1. Arrancar el clúster y crear un namespace

Usa un perfil local dedicado. Ejecuta el resto de comandos en el contexto `datos-aula`, también en las terminales adicionales. Crea una carpeta de trabajo fuera de los manifiestos de ejemplo del repositorio y ejecuta allí los comandos `apply` de la guía.

```bash
minikube start -p datos-aula --driver=docker
kubectl config use-context datos-aula
kubectl get nodes
kubectl create namespace datos-aula
kubectl config set-context --current --namespace=datos-aula
kubectl config get-contexts datos-aula
```

**Comprobación:** el nodo está `Ready` y el contexto apunta al namespace `datos-aula`. ¿Qué componente recibe `kubectl apply` y cuál decide en qué nodo ejecutar el Pod?

## 1. Deployment: mantener viva la fuente

### Ejercicio 1.1. Borrar un Pod y observar su reemplazo

Crea `01-api.yaml`. El programa incluido es infraestructura del ejercicio: no hace falta modificarlo. Lee `selector`, `template` y `replicas` antes de aplicar.

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: event-api
spec:
  replicas: 1
  selector:
    matchLabels:
      app: event-api
  template:
    metadata:
      labels:
        app: event-api
    spec:
      containers:
        - name: api
          image: python:3.12-slim
          command: ["python", "-u", "-c"]
          args:
            - |
              import json
              import os
              from datetime import datetime, timezone
              from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
              from pathlib import Path
              from urllib.parse import urlsplit

              class Handler(BaseHTTPRequestHandler):
                  def do_GET(self):
                      path = urlsplit(self.path).path
                      token = os.environ.get("API_TOKEN")
                      if path == "/livez":
                          status, body = 200, {"live": True}
                      elif path == "/readyz":
                          ready = not Path("/tmp/not-ready").exists()
                          status, body = (200 if ready else 503), {"ready": ready}
                      elif path != "/events":
                          status, body = 404, {"error": "not found"}
                      elif token and self.headers.get("Authorization") != f"Bearer {token}":
                          status, body = 401, {"error": "unauthorized"}
                      else:
                          day = datetime.now(timezone.utc).date().isoformat()
                          count = int(os.environ.get("EVENT_COUNT", "3"))
                          status, body = 200, [
                              {"event_date": day, "event_id": index, "reading": 20 + index / 10}
                              for index in range(1, count + 1)
                          ]
                      body = json.dumps(body).encode()
                      self.send_response(status)
                      self.send_header("Content-Type", "application/json")
                      self.send_header("Content-Length", str(len(body)))
                      self.end_headers()
                      self.wfile.write(body)

              ThreadingHTTPServer(("0.0.0.0", 8080), Handler).serve_forever()
```

```bash
kubectl apply -f 01-api.yaml
kubectl rollout status deployment/event-api --timeout=120s
kubectl get deploy,rs,pods -l app=event-api
kubectl delete pod -l app=event-api
kubectl get pods -l app=event-api -w
```

**Comprobación:** identifica el Pod nuevo y el ReplicaSet que lo creó. El nombre del Pod cambia, pero el Deployment mantiene una réplica. Sal de `-w` con `Ctrl+C`.

### Ejercicio 1.2. Escalar a dos réplicas

Cambia `replicas` a `2` en el YAML, ejecuta `kubectl apply -f 01-api.yaml` y consulta `kubectl get deployment event-api`. Cuando esté listo, la columna `READY` muestra `2/2`. ¿Por qué conviene modificar también el manifiesto en lugar de cambiar sólo el estado del clúster?

## 2. Service: un nombre estable para la fuente

### Ejercicio 2.1. Acceder a la API por DNS interno

Crea `02-red.yaml`. El puerto `80` es el que usan los clientes del Service; el proceso Python escucha en el `8080`. `containerPort` documenta el puerto, no lo abre fuera del clúster.

```yaml
apiVersion: v1
kind: Service
metadata:
  name: event-api
spec:
  type: ClusterIP
  selector:
    app: event-api
  ports:
    - name: http
      port: 80
      targetPort: http
```

Añade este fragmento al contenedor `api` de `01-api.yaml`, al mismo nivel que `image`:

```yaml
ports:
  - name: http
    containerPort: 8080
```

```bash
kubectl apply -f 01-api.yaml -f 02-red.yaml
kubectl rollout status deployment/event-api --timeout=120s
kubectl get endpointslice -l kubernetes.io/service-name=event-api
kubectl run cliente --image=busybox:1.37 --restart=Never --rm -i -- \
  wget -qO- http://event-api/events
```

**Comprobación:** `wget`, ejecutado desde otro Pod, devuelve tres lecturas sin conocer la IP de ninguna réplica.

### Ejercicio 2.2. Acceder a la API desde el portátil

En una terminal ejecuta `kubectl port-forward svc/event-api 8090:80` y en otra, `curl -fsS http://localhost:8090/events`. Debes ver las mismas tres lecturas. Identifica el puerto local (`8090`), el del Service (`80`) y el del contenedor (`8080`). ¿Por qué el Job futuro no necesitará el túnel? Ciérralo al acabar.

## Ejercicio 3. Construir una imagen de Airflow y desplegar su Service

El [Compose del repositorio](../docker-compose.yml) monta los DAGs desde el portátil. Aquí vas a **incluir un DAG en tu imagen**: Kubernetes lo recibirá con la imagen, sin montar una carpeta del host. Usa una carpeta nueva, por ejemplo `airflow-aula`, y guarda estos dos archivos dentro.

**`Dockerfile`**

```dockerfile
FROM apache/airflow:3.1.0-python3.12
COPY --chown=airflow:root dag_aula.py /opt/airflow/dags/dag_aula.py
```

**`dag_aula.py`**

```python
from datetime import datetime, timezone

from airflow.sdk import dag, task


@dag(dag_id="telemetria_imagen_propia", start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
     schedule=None, catchup=False)
def telemetria():
    @task
    def contar_lecturas():
        lecturas = [20.1, 20.2, 20.3]
        print(f"Lecturas de telemetria procesadas: {len(lecturas)}")

    contar_lecturas()


dag_aula = telemetria()
```

En la carpeta `airflow-aula`, construye y etiqueta la imagen. El archivo temporal permite importar exactamente la imagen que acabas de construir, sin publicarla en un registro:

```bash
docker build -t airflow-aula:1.0 .
docker save airflow-aula:1.0 -o airflow-aula.tar
minikube -p datos-aula image load airflow-aula.tar
minikube -p datos-aula image ls | grep -F airflow-aula:1.0
```

Crea `airflow-aula.yaml` en esa misma carpeta. El Deployment ejecuta Airflow en modo `standalone`, con SQLite dentro del contenedor. Es una única réplica desechable para clase, no un despliegue de producción. Como en el bloque 2, el Service es `ClusterIP`: comprueba que su selector coincide con las etiquetas del Pod y que `targetPort` apunta al puerto del contenedor.

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: airflow-aula
spec:
  replicas: 1
  selector:
    matchLabels:
      app: airflow-aula
  template:
    metadata:
      labels:
        app: airflow-aula
    spec:
      containers:
        - name: airflow
          image: airflow-aula:1.0
          imagePullPolicy: Never
          args: ["standalone"]
          env:
            - name: AIRFLOW__CORE__LOAD_EXAMPLES
              value: "false"
          ports:
            - name: http
              containerPort: 8080
          readinessProbe:
            tcpSocket:
              port: http
            periodSeconds: 5
---
apiVersion: v1
kind: Service
metadata:
  name: airflow-aula
spec:
  type: ClusterIP
  selector:
    app: airflow-aula
  ports:
    - name: http
      port: 8080
      targetPort: http
```

```bash
kubectl apply -f airflow-aula.yaml
kubectl rollout status deployment/airflow-aula --timeout=240s
kubectl get deployment,service,pods -l app=airflow-aula
kubectl get service airflow-aula
kubectl port-forward svc/airflow-aula 8088:8080
```

Entra en <http://localhost:8088>. Para iniciar sesión, consulta desde otra terminal las credenciales locales generadas por Airflow con `kubectl exec deploy/airflow-aula -- cat /opt/airflow/simple_auth_manager_passwords.json.generated`. Busca `telemetria_imagen_propia`. Puede tardar unos segundos en aparecer mientras Airflow procesa el DAG. Como comprobación adicional, actívalo y lánzalo manualmente: en el log de `contar_lecturas` deben aparecer tres lecturas procesadas.

**Comprobación:** la interfaz abre a través del Service y aparece tu DAG, que no está en la imagen base. ¿Qué diferencia hay entre `docker build` e `image load`? Si ves `ErrImageNeverPull`, comprueba el perfil y que la etiqueta de `image:` coincide exactamente con la cargada. Si el contenedor arranca pero el Deployment no está listo, consulta `kubectl logs deploy/airflow-aula`.

Cierra el túnel con `Ctrl+C`, ejecuta `kubectl delete -f airflow-aula.yaml` para liberar recursos y sal de la carpeta `airflow-aula` antes de continuar con la API de sensores. Puedes borrar el archivo `airflow-aula.tar`: minikube ya importó la imagen.

## 4. ConfigMap y Secret: configurar sin construir otra imagen

### Ejercicio 4.1. Verificar el token de la API

Crea `03-config.yaml`. Los valores sensibles de este taller son ficticios. El Secret sólo sirve para practicar referencias: Base64 no es cifrado y no se deben versionar credenciales reales.

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: pipeline-config
data:
  EVENT_COUNT: "5"
  EVENT_SOURCE_URL: http://event-api/events
---
apiVersion: v1
kind: Secret
metadata:
  name: event-api-auth
type: Opaque
stringData:
  API_TOKEN: token-solo-aula
---
apiVersion: v1
kind: Secret
metadata:
  name: warehouse-auth
type: Opaque
stringData:
  password: postgres-solo-aula
```

Añade al contenedor `api` en `01-api.yaml`, al mismo nivel que `ports`:

```yaml
env:
  - name: EVENT_COUNT
    valueFrom:
      configMapKeyRef:
        name: pipeline-config
        key: EVENT_COUNT
  - name: API_TOKEN
    valueFrom:
      secretKeyRef:
        name: event-api-auth
        key: API_TOKEN
```

```bash
kubectl apply -f 03-config.yaml -f 01-api.yaml
kubectl rollout status deployment/event-api --timeout=120s
kubectl port-forward svc/event-api 8090:80
```

En otra terminal, comprueba primero un `401` y después un `200` con cinco lecturas:

```bash
curl -sS -o /dev/null -w '%{http_code}\n' http://localhost:8090/events
curl -fsS -H 'Authorization: Bearer token-solo-aula' http://localhost:8090/events
```

No hace falta mostrar el contenido del Secret con `printenv`: que la petición autorizada funcione ya te permite verificarlo.

### Ejercicio 4.2. Cambiar el tamaño del lote con un ConfigMap

Cambia `EVENT_COUNT` a `"8"`, aplica sólo `03-config.yaml` y repite la petición autorizada. Debes seguir viendo cinco lecturas: el contenedor recibió la variable de entorno al arrancar. Cierra el túnel, ejecuta `kubectl rollout restart deployment/event-api`, espera con `kubectl rollout status deployment/event-api --timeout=120s` y vuelve a abrir el túnel. Comprueba que ahora hay ocho lecturas sin haber cambiado la imagen. Cierra el túnel y conserva ese valor para el resto del taller.

## 5. PostgreSQL: la vida del dato no es la del Pod

### Ejercicio 5.1. Guardar una fila en PostgreSQL

Crea `04-warehouse.yaml`. Usamos una sola instancia de PostgreSQL por simplicidad. `Recreate` evita que un rollout del Deployment levante un segundo escritor antes de retirar el anterior. Un PVC `ReadWriteOnce` restringe el montaje de escritura a un nodo, no garantiza un solo escritor por Pod. Esto no es una receta de alta disponibilidad ni sustituye las copias de seguridad.

```yaml
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: warehouse-data
spec:
  accessModes: [ReadWriteOnce]
  resources:
    requests:
      storage: 1Gi
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: warehouse
spec:
  replicas: 1
  strategy:
    type: Recreate
  selector:
    matchLabels:
      app: warehouse
  template:
    metadata:
      labels:
        app: warehouse
    spec:
      containers:
        - name: postgres
          image: postgres:16
          ports:
            - name: postgres
              containerPort: 5432
          env:
            - name: POSTGRES_DB
              value: telemetria
            - name: POSTGRES_USER
              value: aula
            - name: PGDATA
              value: /var/lib/postgresql/data/pgdata
            - name: POSTGRES_PASSWORD
              valueFrom:
                secretKeyRef:
                  name: warehouse-auth
                  key: password
          readinessProbe:
            exec:
              command: [pg_isready, -h, "127.0.0.1", -U, aula, -d, telemetria]
            periodSeconds: 2
          volumeMounts:
            - name: data
              mountPath: /var/lib/postgresql/data
      volumes:
        - name: data
          persistentVolumeClaim:
            claimName: warehouse-data
---
apiVersion: v1
kind: Service
metadata:
  name: warehouse
spec:
  selector:
    app: warehouse
  ports:
    - name: postgres
      port: 5432
      targetPort: postgres
```

```bash
kubectl apply -f 04-warehouse.yaml
kubectl rollout status deployment/warehouse --timeout=180s
kubectl get pvc,pv
kubectl exec deploy/warehouse -- psql -U aula -d telemetria -v ON_ERROR_STOP=1 \
  -c "CREATE TABLE IF NOT EXISTS control (id integer PRIMARY KEY, prueba text);" \
  -c "INSERT INTO control VALUES (1, 'sobrevive') ON CONFLICT DO NOTHING;"
```

**Comprobación:** el PVC aparece como `Bound`. Si sigue `Pending`, consulta `kubectl describe pvc warehouse-data` y `kubectl get storageclass`.

### Ejercicio 5.2. Reemplazar el Pod y volver a consultar la fila

Escala a cero para retirar el Pod sin borrar el PVC y vuelve a escalar a uno:

```bash
kubectl scale deployment/warehouse --replicas=0
kubectl wait --for=delete pod -l app=warehouse --timeout=90s
kubectl scale deployment/warehouse --replicas=1
kubectl rollout status deployment/warehouse --timeout=180s
kubectl exec deploy/warehouse -- psql -U aula -d telemetria -c 'TABLE control;'
```

Si `wait` dice que no encontró Pods, comprueba con `kubectl get pod -l app=warehouse`: es posible que ya haya terminado el borrado. Vuelve a escalar sólo cuando no quede ninguno.

**Comprobación:** el nuevo Pod devuelve `1 | sobrevive`. Localiza en el manifiesto el PVC que solicitó el espacio y la referencia que permite al nuevo Pod volver a montarlo. Identifica con `kubectl get pvc,pv` el PV enlazado.

## 6. Salud y recursos: vivo no significa disponible

### Ejercicio 6.1. Configurar probes, requests y limits

Añade al contenedor `api` de `01-api.yaml`, al mismo nivel que `env`:

```yaml
startupProbe:
  httpGet:
    path: /livez
    port: http
  periodSeconds: 2
  failureThreshold: 15
livenessProbe:
  httpGet:
    path: /livez
    port: http
  periodSeconds: 5
readinessProbe:
  httpGet:
    path: /readyz
    port: http
  periodSeconds: 2
  failureThreshold: 2
resources:
  requests:
    cpu: 50m
    memory: 32Mi
  limits:
    cpu: 250m
    memory: 96Mi
```

```bash
kubectl apply -f 01-api.yaml
kubectl rollout status deployment/event-api --timeout=120s
```

**Comprobación:** el Deployment vuelve a tener dos réplicas disponibles. Localiza el `request` de CPU que usa el scheduler y el límite de memoria que el contenedor no puede superar.

### Ejercicio 6.2. Observar un Pod vivo, pero no disponible

Crea el fichero que provoca un fallo de readiness, observa los endpoints y elimina el fichero para recuperar el Pod:

```bash
POD=$(kubectl get pod -l app=event-api -o jsonpath='{.items[0].metadata.name}')
kubectl exec "$POD" -- touch /tmp/not-ready
kubectl wait --for=condition=Ready=false "pod/$POD" --timeout=30s
kubectl get pods -l app=event-api
kubectl get endpointslice -l kubernetes.io/service-name=event-api \
  -o 'custom-columns=PODS:.endpoints[*].targetRef.name,READY:.endpoints[*].conditions.ready'
kubectl exec "$POD" -- rm /tmp/not-ready
kubectl wait --for=condition=Ready "pod/$POD" --timeout=30s
```

**Comprobación:** durante el fallo, el Pod sigue `Running`, su endpoint figura como `ready=false` y `RESTARTS` no aumenta. La otra réplica sigue disponible. Explica por qué el Service deja de enviar tráfico a ese Pod sin que Kubernetes reinicie el contenedor.

## 7. Job manual: extraer, cargar y reintentar sin duplicar

### Ejercicio 7.1. Ejecutar una carga manual y leer sus logs

Crea `05-pipeline.yaml`. Definimos el CronJob **suspendido** para reutilizar su `jobTemplate` como Job manual sin mantener dos copias del ETL. El `initContainer` extrae JSON, normaliza los campos a CSV y deja el fichero en un `emptyDir` compartido. Sólo después arranca la carga. Su transacción vuelca primero a una tabla temporal y finalmente inserta en destino, usando `(event_date, event_id)` como clave de idempotencia. Una reejecución del mismo lote diario no añade filas; una fecha UTC distinta sí.

```yaml
apiVersion: batch/v1
kind: CronJob
metadata:
  name: telemetria-etl
spec:
  schedule: "*/2 * * * *"
  timeZone: Etc/UTC
  suspend: true
  concurrencyPolicy: Forbid
  startingDeadlineSeconds: 60
  successfulJobsHistoryLimit: 2
  failedJobsHistoryLimit: 2
  jobTemplate:
    spec:
      backoffLimit: 2
      activeDeadlineSeconds: 90
      template:
        spec:
          restartPolicy: Never
          initContainers:
            - name: extraer
              image: python:3.12-slim
              command: ["python", "-u", "-c"]
              args:
                - |
                  import csv
                  import json
                  import os
                  from urllib.request import Request, urlopen

                  request = Request(os.environ["EVENT_SOURCE_URL"], headers={
                      "Authorization": "Bearer " + os.environ["API_TOKEN"],
                  })
                  with urlopen(request, timeout=10) as response:
                      events = json.load(response)
                  columns = ["event_date", "event_id", "reading"]
                  with open("/batch/events.csv", "w", newline="") as output:
                      writer = csv.writer(output)
                      writer.writerows([event[column] for column in columns] for event in events)
                  print(f"Extraidas {len(events)} lecturas")
              env:
                - name: EVENT_SOURCE_URL
                  valueFrom:
                    configMapKeyRef:
                      name: pipeline-config
                      key: EVENT_SOURCE_URL
                - name: API_TOKEN
                  valueFrom:
                    secretKeyRef:
                      name: event-api-auth
                      key: API_TOKEN
              resources:
                requests: {cpu: 25m, memory: 32Mi}
                limits: {cpu: 200m, memory: 96Mi}
              volumeMounts:
                - name: batch
                  mountPath: /batch
          containers:
            - name: cargar
              image: postgres:16
              command: ["sh", "-ec"]
              args:
                - |
                  psql -v ON_ERROR_STOP=1 <<'SQL'
                  BEGIN;
                  CREATE TABLE IF NOT EXISTS lecturas (
                    event_date date NOT NULL,
                    event_id integer NOT NULL,
                    reading numeric NOT NULL,
                    PRIMARY KEY (event_date, event_id)
                  );
                  CREATE TEMP TABLE stage_lecturas (LIKE lecturas) ON COMMIT DROP;
                  \copy stage_lecturas (event_date, event_id, reading) FROM '/batch/events.csv' WITH (FORMAT csv)
                  INSERT INTO lecturas SELECT * FROM stage_lecturas
                    ON CONFLICT (event_date, event_id) DO NOTHING;
                  COMMIT;
                  SQL
              env:
                - name: PGHOST
                  value: warehouse
                - name: PGPORT
                  value: "5432"
                - name: PGDATABASE
                  value: telemetria
                - name: PGUSER
                  value: aula
                - name: PGCONNECT_TIMEOUT
                  value: "10"
                - name: PGPASSWORD
                  valueFrom:
                    secretKeyRef:
                      name: warehouse-auth
                      key: password
              resources:
                requests: {cpu: 25m, memory: 32Mi}
                limits: {cpu: 200m, memory: 128Mi}
              volumeMounts:
                - name: batch
                  mountPath: /batch
                  readOnly: true
          volumes:
            - name: batch
              emptyDir: {}
```

```bash
kubectl apply -f 05-pipeline.yaml
kubectl create job --from=cronjob/telemetria-etl carga-01
kubectl wait --for=condition=complete job/carga-01 --timeout=120s
kubectl logs job/carga-01 -c extraer
kubectl logs job/carga-01 -c cargar
```

**Comprobación:** en un destino nuevo, con `EVENT_COUNT=8`, el Job completa. La extracción registra ocho lecturas y la carga muestra `COPY 8` e `INSERT 0 8`. Localiza dónde se guarda el CSV intermedio y dónde quedan las filas al terminar.

### Ejercicio 7.2. Repetir la carga y comprobar el recuento

```bash
kubectl create job --from=cronjob/telemetria-etl carga-02
kubectl wait --for=condition=complete job/carga-02 --timeout=120s
kubectl logs job/carga-02 -c cargar
kubectl exec deploy/warehouse -- psql -U aula -d telemetria \
  -c 'SELECT event_date, count(*) FROM lecturas GROUP BY event_date ORDER BY event_date;'
```

**Comprobación:** si las dos ejecuciones son de la misma fecha UTC, el segundo Job completa con `COPY 8` e `INSERT 0 0`. La consulta sigue devolviendo ocho filas para esa fecha. Identifica la clave que permite reintentar la carga aunque la primera ejecución ya haya hecho `COMMIT`.

**Diagnóstico guiado:** si un Job no completa, identifica primero el Pod con `kubectl get pods -l job-name=carga-01`. Usa `kubectl describe pod NOMBRE` si no arranca, `kubectl logs NOMBRE -c extraer` si falla la extracción y `kubectl logs NOMBRE -c cargar` si falla SQL. Distingue entre un `401`, un fallo de DNS y un error de autenticación de PostgreSQL. Como prueba opcional, antes de activar la programación, cambia temporalmente `EVENT_SOURCE_URL` a `http://event-api/no-existe`, aplica la configuración y ejecuta `kubectl create job --from=cronjob/telemetria-etl carga-error`. Debe fallar en `extraer` sin insertar filas. Restaura la URL y reaplica la configuración.

## 8. CronJob: automatizar sin confundir horario con garantía de entrega

### Ejercicio 8.1. Observar una ejecución programada

En `05-pipeline.yaml`, cambia `suspend: true` a `suspend: false`. Antes de aplicar, predice en qué minutos UTC puede arrancar un Job con `*/2 * * * *`. `startingDeadlineSeconds: 60` limita cuánto puede retrasarse el arranque de una ejecución programada; `activeDeadlineSeconds: 90` limita cuánto puede durar un Job ya iniciado. Al quitar la suspensión puede ejecutarse un disparo pendiente si sigue dentro de su plazo.

```bash
kubectl apply -f 05-pipeline.yaml
kubectl get cronjob telemetria-etl
kubectl get jobs --watch
```

Cuando aparezca un Job `telemetria-etl-…` y complete, sal de `--watch` con `Ctrl+C` y consulta sus logs sin depender del nombre generado:

```bash
JOB=$(kubectl get jobs -o name | grep '^job.batch/telemetria-etl-' | head -n 1)
kubectl logs "$JOB" -c cargar
kubectl get cronjob telemetria-etl
kubectl exec deploy/warehouse -- psql -U aula -d telemetria \
  -c 'SELECT event_date, count(*) FROM lecturas GROUP BY event_date ORDER BY event_date;'
```

**Comprobación:** aparece `LAST SCHEDULE`, un Job programado completa y el recuento se mantiene para la misma fecha. Explica por qué `Forbid` evita solapes entre Jobs programados por *ese* CronJob, pero no con uno lanzado a mano.

### Ejercicio 8.2. Suspender la programación

Vuelve a poner `suspend: true`, aplica `05-pipeline.yaml` y consulta `kubectl get cronjob telemetria-etl`. La columna `SUSPEND` muestra `True`. Suspender impide nuevos disparos programados, pero no detiene los Jobs que ya arrancaron. Para cerrar el bloque, piensa qué parámetro necesitarías para cargar cinco fechas históricas y qué aportaría Airflow para ese backfill. Lanzar cinco Jobs manuales con este código sólo vuelve a leer el día actual.

## Ejercicios opcionales

### Demo de HPA: observar cómo aumentan las réplicas con carga

Puedes hacer esta demo justo después del ejercicio 6.2 (§8.3 de la teoría). Para ahorrar tiempo en clase, activa antes `minikube addons enable metrics-server -p datos-aula`. Antes de empezar, comprueba que `kubectl top pods -l app=event-api` muestra el consumo de CPU de las dos réplicas.

Crea `hpa-api.yaml`. No cambies los `requests` ni los `limits` para esta prueba: lo que debe cambiar es el consumo medido. Con un `request` de `50m` por Pod, un objetivo del 60 % equivale a unos `30m` de CPU de media por Pod.

```yaml
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: event-api
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: event-api
  minReplicas: 2
  maxReplicas: 4
  metrics:
    - type: Resource
      resource:
        name: cpu
        target:
          type: Utilization
          averageUtilization: 60
```

Aplica el HPA y deja esta terminal observando el porcentaje de CPU y la columna `REPLICAS`. Espera a que aparezca una métrica en lugar de `<unknown>` antes de generar tráfico.

```bash
kubectl apply -f hpa-api.yaml
kubectl get hpa event-api -w
```

En otra terminal, crea un Pod temporal con ocho clientes concurrentes. Sólo envía peticiones al Service interno del taller y Kubernetes detiene el contenedor tras tres minutos como máximo. La primera petición comprueba la ruta y el token antes de iniciar la carga.

```bash
kubectl run hpa-carga --image=busybox:1.37 --restart=Never \
  --overrides='{"spec":{"activeDeadlineSeconds":180}}' --command -- sh -ec '
    url=http://event-api/events
    auth="Authorization: Bearer token-solo-aula"
    wget -T 2 -O /dev/null --header "$auth" "$url"
    for client in 1 2 3 4 5 6 7 8; do
      while true; do
        wget -q -T 2 -O /dev/null --header "$auth" "$url" || sleep 1
      done &
    done
    wait
  '
```

**Comprobación:** `kubectl top pods -l app=event-api` debe mostrar más CPU bajo carga. Si se mantiene lo bastante por encima del objetivo, verás que el HPA pide más de dos réplicas; confirma con `kubectl get deployment event-api` que los Pods nuevos llegan a estar disponibles. Si no sube, consulta `kubectl logs hpa-carga` para comprobar la primera petición y `kubectl describe hpa event-api` para distinguir entre falta de métricas y consumo insuficiente.

Para quitar la carga, ejecuta `kubectl delete pod hpa-carga --ignore-not-found`. El consumo debería bajar antes que el número de réplicas: el HPA puede tardar varios minutos en reducirlas. No hace falta esperar para seguir la clase. Cuando termines la demo, elimina el HPA con `kubectl delete -f hpa-api.yaml` y recupera las dos réplicas con `kubectl scale deployment/event-api --replicas=2`. Mientras el HPA esté activo, no reapliques un manifiesto con un número fijo de réplicas.

### Rollout y rollback

Ejecuta `kubectl set image deployment/event-api api=python:tag-inexistente-aula` y observa `kubectl get pods -l app=event-api` y `kubectl rollout status deployment/event-api --timeout=45s`. Explica por qué la revisión nueva puede atascarse mientras la anterior sirve tráfico. Recupera la revisión anterior con `kubectl rollout undo deployment/event-api` y comprueba el rollout.

## Cierre: comparación con Compose y limpieza

En el [Compose del repositorio](../docker-compose.yml), localiza los equivalentes al nombre interno del Service y al volumen de PostgreSQL. ¿Qué orquestaba Airflow que este CronJob no resuelve? Antes de llevar el ejemplo a producción habría que añadir, como mínimo, un usuario de carga con permisos limitados, gestión de credenciales, copias de seguridad y alertas.

Cierra cualquier port-forward. La siguiente orden borra los recursos de la práctica, incluido el PVC. El destino del volumen depende de la política de reclamación del PV.

```bash
kubectl --context datos-aula delete namespace datos-aula
minikube stop -p datos-aula
```
