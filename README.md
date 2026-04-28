# Data Platform — Apache Airflow 3.2.0 cluster en AWS

Cluster distribuido de Apache Airflow 3.2.0 con CeleryExecutor sobre AWS,
desplegado en 6 EC2 (1 proxy público + 5 privadas).

## Arquitectura

```
                          INTERNET
                              │
                              ▼
                    ┌─────────────────────┐
                    │  Internet Gateway   │
                    └──────────┬──────────┘
                               │
   ┌───────────────────────────┴─────────────────────────────┐
   │                  VPC 10.0.0.0/16                         │
   │                                                          │
   │  ┌───────── PUBLIC SUBNET 10.0.1.0/24 ──────────────┐  │
   │  │                                                    │  │
   │  │   ┌────────────────┐      ┌─────────────────┐    │  │
   │  │   │ PROXY (Nginx)  │      │  NAT Gateway    │    │  │
   │  │   │ Elastic IP     │      │  + Elastic IP   │    │  │
   │  │   │ Bastión SSH    │      └────────┬────────┘    │  │
   │  │   └────────┬───────┘               │             │  │
   │  └────────────┼───────────────────────┼─────────────┘  │
   │               │                       │                 │
   │  ┌──── PRIVATE SUBNET 10.0.2.0/24 ────┼─────────────┐  │
   │  │            │                       │             │  │
   │  │  ┌─────────▼──────┐  ┌─────────────▼──────────┐ │  │
   │  │  │ MASTER         │  │ RABBITMQ               │ │  │
   │  │  │ t3.medium      │◄─┤ t3.small               │ │  │
   │  │  │ - api-server   │  │ - amqp:5672            │ │  │
   │  │  │ - scheduler    │  │ - mgmt UI:15672        │ │  │
   │  │  │ - dag-proc     │  └────────────────────────┘ │  │
   │  │  │ - triggerer    │                              │  │
   │  │  │ - postgres     │                              │  │
   │  │  └────┬───────────┘                              │  │
   │  │       │                                          │  │
   │  │  ┌────▼─────┐  ┌────────┐  ┌────────┐           │  │
   │  │  │ worker-1 │  │worker-2│  │worker-3│           │  │
   │  │  └──────────┘  └────────┘  └────────┘           │  │
   │  └──────────────────────────────────────────────────┘  │
   └──────────────────────────────────────────────────────────┘
```

## Estructura del repo

```
data-platform/
├── Dockerfile              ← imagen base (apache/airflow:3.2.0)
├── master/
│   ├── docker-compose.yml  ← postgres + 4 servicios airflow
│   └── .env.template
├── worker/
│   ├── docker-compose.yml  ← celery worker
│   └── .env.template
├── rabbitmq/
│   ├── docker-compose.yml  ← rabbitmq:3.13-management
│   └── .env.template
├── pipelines/
│   ├── dags/               ← DAGs de Airflow
│   └── tasks/              ← código de las tasks
└── docs/
    ├── nginx-rabbitmq.conf ← config del proxy inverso
    └── deploy.md           ← guía paso a paso
```

## Despliegue — orden estricto

### 1. Pre-requisitos en cada EC2

Ejecutar **una vez** en master, rabbitmq y los 3 workers:

```bash
# Docker + Docker Compose plugin
sudo apt-get update
sudo apt-get install -y docker.io docker-compose-v2 git
sudo usermod -aG docker ubuntu
newgrp docker
```

### 2. Clonar el repo

En **master** y en los **3 workers** (rabbitmq NO necesita el repo entero):

```bash
cd ~
git clone <URL_DEL_REPO> data-platform
cd data-platform
```

En **rabbitmq** basta con clonar y entrar a `rabbitmq/`:

```bash
cd ~ && git clone <URL_DEL_REPO> data-platform
cd data-platform/rabbitmq
```

### 3. Generar secretos compartidos

En tu laptop (o en una sola EC2), generá los 3 secretos que deben ser
**idénticos** entre master y workers:

```bash
# Fernet key
python3 -c "from cryptography.fernet import Fernet; print('FERNET=' + Fernet.generate_key().decode())"

# JWT secret
python3 -c "import secrets; print('JWT=' + secrets.token_hex(32))"

# API secret key
python3 -c "import secrets; print('API_SECRET=' + secrets.token_hex(32))"
```

Anótalos. Los vas a pegar en cada `.env`.

### 4. Levantar RabbitMQ (primero)

En la EC2 **rabbitmq**:

```bash
cd ~/data-platform/rabbitmq
cp .env.template .env
# Edita .env: RABBITMQ_PASS=<elige_una_password>
nano .env

docker compose up -d
docker compose logs -f rabbitmq   # Ctrl+C cuando veas "Server startup complete"
```

Verificá:

```bash
docker compose ps           # rabbitmq debe estar "healthy"
ss -tnlp | grep -E '5672|15672'   # ambos puertos LISTEN
```

### 5. Levantar el master

En la EC2 **master**:

```bash
cd ~/data-platform/master
cp .env.template .env
nano .env
# Reemplaza:
#   <GENERA_UN_PASSWORD_FUERTE>           → tu password de Postgres
#   <GENERA_UNA_FERNET_KEY>               → la fernet del paso 3
#   <GENERA_UN_SECRET_DE_64_CHARS>        → API_SECRET del paso 3
#   <GENERA_UN_JWT_SECRET_DE_64_CHARS>    → JWT del paso 3
#   <RABBITMQ_PASS>                       → la password de RabbitMQ del paso 4
#   <RABBITMQ_PRIVATE_IP>                 → IP privada de la EC2 rabbitmq
#   <ELASTIC_IP_PROXY_O_DOMINIO>          → IP elástica del proxy
#   <CAMBIA_ESTE_PASSWORD>                → password del user admin de la UI

# Primer arranque: corre la migración de la DB y crea el user admin.
docker compose up airflow-init
# Esperá a que termine con código 0.

# Segundo arranque: levanta el resto de servicios.
docker compose up -d

# Verificar
docker compose ps
docker compose logs -f airflow-apiserver
```

### 6. Levantar los workers

En **cada** worker (worker-1, worker-2, worker-3):

```bash
cd ~/data-platform/worker
cp .env.template .env
nano .env
# Reemplaza:
#   <worker-N>                            → worker-1 / worker-2 / worker-3 (único)
#   <MISMA_FERNET_KEY_DEL_MASTER>         → la misma del master
#   <MISMO_JWT_SECRET_DEL_MASTER>         → el mismo del master
#   <POSTGRES_PASSWORD>                   → la misma del master
#   <RABBITMQ_PASS>                       → la misma del rabbitmq
#   <MASTER_PRIVATE_IP>                   → IP privada de la EC2 master
#   <RABBITMQ_PRIVATE_IP>                 → IP privada de la EC2 rabbitmq

docker compose up -d
docker compose logs -f airflow-worker
```

Cuando veas `celery@worker-1 ready.` el worker está conectado al broker.

### 7. Verificación end-to-end

Desde el master:

```bash
docker compose exec airflow-scheduler airflow celery inspect ping
```

Debe responder con los 3 workers:

```
->  celery@worker-1: OK
->  celery@worker-2: OK
->  celery@worker-3: OK
```

### 8. Configurar Nginx en el proxy

Ver `docs/nginx-rabbitmq.conf` y `docs/deploy.md`.

## Troubleshooting frecuente

| Síntoma | Causa probable | Cómo revisar |
|---|---|---|
| Worker logs: `OperationalError: could not connect to server` | SG no permite 5432 desde sg-workers, o IP incorrecta | `nc -zv <master_priv> 5432` desde el worker |
| Worker logs: `Connection refused` al broker | RabbitMQ no levantado, o SG bloquea 5672 | `nc -zv <rabbitmq_priv> 5672` desde el worker |
| api-server: `ValueError: api_auth/jwt_secret must be set` | Falta `AIRFLOW__API_AUTH__JWT_SECRET` en `.env` | Genera y pone el mismo valor en master + workers |
| Tasks quedan en `queued` para siempre | Workers no consumen la cola correcta | Verifica `QUEUES=default` en worker.env coincide con la queue del DAG |
| `Forbidden` 403 al ejecutar tasks | JWT secret distinto entre master y workers | Re-pega el mismo `AIRFLOW__API_AUTH__JWT_SECRET` en todos |
| UI carga pero login da 401 loop | `AIRFLOW__API__BASE_URL` incorrecto | Debe ser exactamente la URL pública por la que entras |

## Referencias oficiales

- [Apache Airflow 3.2.0 — Running in Docker](https://airflow.apache.org/docs/apache-airflow/3.2.0/howto/docker-compose/index.html)
- [Apache Airflow 3.2.0 — Configuration Reference](https://airflow.apache.org/docs/apache-airflow/3.2.0/configurations-ref.html)
- [Apache Airflow 3.2.0 — DAG Processor](https://airflow.apache.org/docs/apache-airflow/3.2.0/core-concepts/dag-processor.html)
- [Apache Airflow — JWT API Authentication](https://airflow.apache.org/docs/apache-airflow/stable/security/api.html)
- [Celery Executor en Airflow](https://airflow.apache.org/docs/apache-airflow-providers-celery/stable/celery_executor.html)
- [RabbitMQ — Configure](https://www.rabbitmq.com/docs/configure)
- [RabbitMQ — Memory Alarms](https://www.rabbitmq.com/docs/memory)
#   a i r f l o w - s c o r p i u s  
 #   a i r f l o w - s c o r p i u s  
 #   a i r f l o w - s c o r p i u s  
 #   a i r f l o w - s c o r p i u s  
 #   s c o r p i u s - a i r f l o w - 2  
 #   s c o r p i u s - a i r f l o w - 2  
 