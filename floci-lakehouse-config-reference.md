# Reference: Dockerized AWS Lakehouse on Floci (from the OneShop project)

This document describes a working local lakehouse setup in which every AWS service
(S3, Glue Data Catalog, Athena, RDS, STS) is emulated by **Floci**
(https://floci.io), and Spark + Iceberg do the compute. Use it as the
specification for rebuilding the same platform for an **ELT** project. It
covers what to keep exactly as written, what to replace, and the failures to avoid.

Section 1 lists the rules every rebuild must follow. Sections 2–8 give copy-ready config. Section 9 lists
known emulator limits. Section 10 covers the ELT-specific changes.

---

## 1. Rules the rebuild must follow

1. **Pin the Floci image** to `floci/floci:nightly-11152026` (or the first stable
   release ≥ 2.6.0 that includes Glue's Iceberg REST endpoint at `/iceberg`).
   Never use `latest`. Release 2.5.0 and earlier lack the endpoint.
2. **The AWS access key ID must be exactly 12 digits** (`000000000000`). Floci
   treats a 12-digit key as the AWS account ID.
3. **The Iceberg catalog `warehouse` value is the account ID** (`000000000000`),
   **not** an `s3://` path. It must equal the access key ID from rule 2.
4. **All Glue Iceberg REST requests must be SigV4-signed** (`signing-name=glue`).
   That requires the `iceberg-aws-bundle` jar (Spark) and the `rest-sigv4` extra
   (PyIceberg).
5. **Use the right endpoint for where the code runs:**
   - inside Docker: `http://floci:4566` (the Compose service name)
   - on the host laptop: `http://localhost:4566`
6. **Set `AWS_ENDPOINT_URL`** in every container that calls AWS. Then boto3 and the
   AWS CLI reach Floci with no code changes, and the same code runs on real AWS.
7. **Use path-style S3 access** everywhere (Iceberg S3FileIO, Hadoop S3A,
   PyIceberg).
8. **Every Glue database needs a `LocationUri`** (in SQL: `CREATE DATABASE x LOCATION
   's3://warehouse/x'`). Without it, Floci's Glue rejects `CREATE TABLE`.
9. **Every setup script must be idempotent**: check whether a resource exists
   before creating it. Containers restart, and setup scripts rerun each time.
10. **Mount the Docker socket into Floci.** Athena (a DuckDB engine) and the web
    console run as sidecar containers that Floci starts itself.
11. **Turn off the Iceberg catalog cache** (`cache-enabled=false`). Several
    writers (jobs, notebooks, Athena, PyIceberg) commit to the same tables.
12. **Keep jar versions matched to the bundled Hadoop** (see Section 5).

---

## 2. Architecture

```
┌──────────────── docker network: lakehouse_net ─────────────────┐
│                                                                │
│  floci  (:4566)            spark-iceberg (:8888 Jupyter,       │
│   ├─ S3                        :4040 Spark UI)                 │
│   ├─ Glue Data Catalog  ◄──── Spark 3.5 + Iceberg 1.9.2        │
│   │   └─ /iceberg (REST)      PyIceberg, AWS CLI, boto3        │
│   ├─ Athena (DuckDB sidecar)                                   │
│   ├─ RDS Postgres (sidecar)  ◄── loader container (one-shot):  │
│   └─ STS                         creates sources, seeds data   │
└────────────────────────────────────────────────────────────────┘
```

| Role | Container | Lifetime |
|---|---|---|
| AWS emulator | `floci` | long-running |
| Compute (Spark, Jupyter, CLI tools) | `spark-iceberg` | long-running |
| Source seeder | `loadgen` | runs once and exits; safe to rerun |

Data flow: **sources (RDS Postgres, S3 landing bucket) → Spark → Iceberg tables
(Parquet in S3, metadata in Glue) → queried by Spark SQL / PyIceberg / Athena.**

**Compose layout:** a base file for the platform, plus overlay files for each
project's additions. Always pass both:

```bash
docker compose -f docker-compose.yaml -f compose-<project>.yaml up -d --build
```

The overlay does not redefine `floci`, so the emulator and its state keep running
when the overlay is added or rebuilt.

### Directory layout

```
.
├── docker-compose.yaml        # base: floci + spark-iceberg
├── compose-<project>.yaml     # overlay: sources, jobs mount, extra services
├── .env.example               # host-side AWS env vars
├── init/01-bootstrap-lake.sh  # idempotent buckets + Glue databases
├── spark/
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── spark-defaults.conf
│   ├── .pyiceberg.yaml
│   ├── ipython-startup.py
│   └── log4j2.properties
├── loadgen/                   # source seeder (replace for your project)
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── bootstrap.sql
│   └── generate_load.py
├── jobs/                      # spark-submit jobs
├── notebooks/
└── data/
```

---

## 3. Base Compose file (`docker-compose.yaml`)

```yaml
services:
  floci:
    image: floci/floci:nightly-11152026   # pinned; see rule 1
    container_name: floci
    networks:
      lakehouse_net:
    ports:
      - 4566:4566   # all AWS APIs. Do NOT map 4500: the console sidecar takes it.
    environment:
      - FLOCI_STORAGE_MODE=hybrid         # keeps state across restarts; `memory` = clean slate
      - FLOCI_SERVICES_UI_ENABLED=true
      - FLOCI_DEFAULT_ACCOUNT_ID=000000000000
      - AWS_DEFAULT_REGION=us-east-1
    volumes:
      - /var/run/docker.sock:/var/run/docker.sock   # Athena + console sidecars
    # No healthcheck override: the image ships its own. It has no curl,
    # so a curl-based healthcheck can never pass.

  spark-iceberg:
    container_name: spark-iceberg
    build: spark/
    networks:
      lakehouse_net:
    depends_on:
      floci:
        condition: service_healthy
    volumes:
      - ./notebooks:/home/iceberg/notebooks
      - ./data:/home/iceberg/data
      - ./init:/opt/init:ro
    # Bootstrap runs here because the Floci image has no AWS CLI.
    command: ["sh", "-c", "/opt/init/01-bootstrap-lake.sh && exec /bin/notebook"]
    environment:
      - AWS_ACCESS_KEY_ID=000000000000    # 12 digits = account id
      - AWS_SECRET_ACCESS_KEY=test
      - AWS_REGION=us-east-1
      - AWS_DEFAULT_REGION=us-east-1
      - AWS_ENDPOINT_URL=http://floci:4566
      - AWS_PAGER=                        # image has no `less`; CLI fails without this
    ports:
      - 8888:8888    # Jupyter
      - 4040:4040    # Spark driver UI

networks:
  lakehouse_net:
```

### Overlay pattern (`compose-<project>.yaml`)

```yaml
services:
  spark-iceberg:
    volumes:
      - ./jobs:/home/iceberg/jobs        # spark-submit /home/iceberg/jobs/<job>.py

  loadgen:
    build: loadgen/
    container_name: loadgen
    init: true
    networks:
      lakehouse_net:
    depends_on:
      floci:
        condition: service_healthy
    environment:
      - AWS_ACCESS_KEY_ID=000000000000
      - AWS_SECRET_ACCESS_KEY=test
      - AWS_REGION=us-east-1
      - AWS_DEFAULT_REGION=us-east-1
      - AWS_ENDPOINT_URL=http://floci:4566
```

Any new container that talks to AWS (an orchestrator, dbt, etc.) needs the same
five `AWS_*` variables and the `lakehouse_net` network.

### Host environment (`.env.example`)

```bash
AWS_ACCESS_KEY_ID=000000000000
AWS_SECRET_ACCESS_KEY=test
AWS_DEFAULT_REGION=us-east-1
AWS_ENDPOINT_URL=http://localhost:4566
```

Use it from the host with `set -a; . ./.env.example; set +a`, then run `aws s3 ls`, etc.

---

## 4. Bootstrap script (`init/01-bootstrap-lake.sh`)

Idempotent. Creates the lake bucket, the Athena results bucket, and the Glue
databases (each with a `LocationUri`; see rule 8).

```sh
#!/bin/sh
set -eu
ENDPOINT="${AWS_ENDPOINT_URL:-http://localhost:4566}"

ensure_bucket() {
  if aws --endpoint-url "$ENDPOINT" s3api head-bucket --bucket "$1" >/dev/null 2>&1; then
    echo "[bootstrap] s3://$1 exists"
  else
    echo "[bootstrap] creating s3://$1"
    aws --endpoint-url "$ENDPOINT" s3 mb "s3://$1"
  fi
}

ensure_database() {   # $1 = name, $2 = description
  if aws --endpoint-url "$ENDPOINT" glue get-database --name "$1" >/dev/null 2>&1; then
    echo "[bootstrap] Glue database '$1' exists"
  else
    echo "[bootstrap] creating Glue database '$1'"
    aws --endpoint-url "$ENDPOINT" glue create-database \
      --database-input "{\"Name\":\"$1\",\"Description\":\"$2\",\"LocationUri\":\"s3://warehouse/$1\"}"
  fi
}

ensure_bucket warehouse
ensure_bucket athena-results
# For ELT, create one database per layer, e.g.:
# ensure_database raw     "Raw landed data"
# ensure_database staging "Cleaned / typed models"
# ensure_database marts   "Business-facing models"

echo "[bootstrap] done"
```

Make it executable (`chmod +x`).

---

## 5. Spark image

### `spark/Dockerfile`

```dockerfile
FROM python:3.10-bookworm

RUN apt-get update && \
    apt-get install -y --no-install-recommends curl vim unzip openjdk-17-jre-headless && \
    apt-get clean && rm -rf /var/lib/apt/lists/*

# AWS CLI v2
RUN curl -fsSL "https://awscli.amazonaws.com/awscli-exe-linux-$(uname -m).zip" -o awscliv2.zip && \
    unzip -q awscliv2.zip && ./aws/install && rm -rf awscliv2.zip aws

# pyspark from PyPI bundles the full Spark runtime
COPY requirements.txt .
RUN pip3 install --no-cache-dir -r requirements.txt

ENV SPARK_HOME=/usr/local/lib/python3.10/site-packages/pyspark
ENV SPARK_MAJOR_VERSION=3.5
ENV ICEBERG_VERSION=1.9.2

# Iceberg runtime
RUN curl -fsSL https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-${SPARK_MAJOR_VERSION}_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-${SPARK_MAJOR_VERSION}_2.12-${ICEBERG_VERSION}.jar \
    -o ${SPARK_HOME}/jars/iceberg-spark-runtime-${SPARK_MAJOR_VERSION}_2.12-${ICEBERG_VERSION}.jar

# Iceberg AWS bundle: S3FileIO, AWS SDK v2, SigV4 signer (required by Glue REST)
RUN curl -fsSL https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar \
    -o ${SPARK_HOME}/jars/iceberg-aws-bundle-${ICEBERG_VERSION}.jar

# S3A for raw (non-Iceberg) files + Postgres JDBC.
# hadoop-aws 3.3.4 matches pyspark 3.5.2's Hadoop; SDK 1.12.262 is what it was built against.
RUN curl -fsSL https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
      -o ${SPARK_HOME}/jars/hadoop-aws-3.3.4.jar && \
    curl -fsSL https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
      -o ${SPARK_HOME}/jars/aws-java-sdk-bundle-1.12.262.jar && \
    curl -fsSL https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.6/postgresql-42.7.6.jar \
      -o ${SPARK_HOME}/jars/postgresql-42.7.6.jar

# Launcher: JupyterLab as the PySpark driver
RUN echo '#! /bin/sh' >> /bin/notebook \
 && echo 'export PYSPARK_DRIVER_PYTHON=jupyter-lab' >> /bin/notebook \
 && echo "export PYSPARK_DRIVER_PYTHON_OPTS=\"--notebook-dir=/home/iceberg/notebooks --ip='*' --IdentityProvider.token='' --port=8888 --no-browser --allow-root\"" >> /bin/notebook \
 && echo "pyspark" >> /bin/notebook \
 && chmod u+x /bin/notebook

COPY spark-defaults.conf log4j2.properties ${SPARK_HOME}/conf/
COPY .pyiceberg.yaml /root/.pyiceberg.yaml
COPY ipython-startup.py /root/.ipython/profile_default/startup/00-spark-sql.py

RUN mkdir -p /home/iceberg/notebooks
WORKDIR /home/iceberg
CMD ["/bin/notebook"]
```

Jars in `$SPARK_HOME/jars` load for notebooks and `spark-submit` alike, so jobs
never need `--jars`.

### Version matrix (keep these together)

| Component | Version | Constraint |
|---|---|---|
| Python base | 3.10-bookworm | `SPARK_HOME` path depends on 3.10 |
| pyspark | 3.5.2 | determines Hadoop 3.3.4 |
| iceberg-spark-runtime | 3.5_2.12 : 1.9.2 | Spark 3.5, Scala 2.12 |
| iceberg-aws-bundle | 1.9.2 | must equal the Iceberg runtime version |
| hadoop-aws | 3.3.4 | must equal pyspark's bundled Hadoop |
| aws-java-sdk-bundle | 1.12.262 | must match hadoop-aws 3.3.4 |
| postgresql JDBC | 42.7.6 | — |
| pyiceberg | 0.12.0 with `rest-sigv4` | ≥ this for Glue SigV4 support |

### `spark/requirements.txt`

```
pyspark==3.5.2
jupyterlab==4.2.5
pyiceberg[pyarrow,duckdb,pandas,rest-sigv4]==0.12.0
boto3==1.35.36
```

### `spark/ipython-startup.py`

```python
import os
from IPython.core.magic import register_cell_magic
from pyspark.sql import SparkSession

# Kernels inherit PYSPARK_DRIVER_PYTHON=jupyter-lab; without removing it,
# `!spark-submit job.py` in a notebook launches another JupyterLab.
os.environ.pop("PYSPARK_DRIVER_PYTHON", None)
os.environ.pop("PYSPARK_DRIVER_PYTHON_OPTS", None)

@register_cell_magic
def sql(line, cell):
    return SparkSession.builder.getOrCreate().sql(cell).toPandas()

del sql, os
```

---

## 6. Catalog configuration

There are **two separate paths to S3**: Iceberg tables go through the Glue REST catalog
plus S3FileIO, and raw landing files go through Hadoop S3A (`s3a://...`).

### `spark/spark-defaults.conf`

```properties
spark.sql.extensions                            org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions

# Glue Iceberg REST catalog (Floci serves it at /iceberg).
# Real AWS: uri=https://glue.us-east-1.amazonaws.com/iceberg and drop the s3.* lines.
spark.sql.catalog.glue                          org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.glue.type                     rest
spark.sql.catalog.glue.uri                      http://floci:4566/iceberg
spark.sql.catalog.glue.warehouse                000000000000
spark.sql.catalog.glue.rest.auth.type           sigv4
spark.sql.catalog.glue.rest.signing-name        glue
spark.sql.catalog.glue.rest.signing-region      us-east-1
spark.sql.catalog.glue.cache-enabled            false

# Iceberg data plane
spark.sql.catalog.glue.io-impl                  org.apache.iceberg.aws.s3.S3FileIO
spark.sql.catalog.glue.s3.endpoint              http://floci:4566
spark.sql.catalog.glue.s3.path-style-access     true

# Raw files via S3A
spark.hadoop.fs.s3a.endpoint                    http://floci:4566
spark.hadoop.fs.s3a.path.style.access           true
spark.hadoop.fs.s3a.aws.credentials.provider    com.amazonaws.auth.EnvironmentVariableCredentialsProvider

spark.sql.defaultCatalog                        glue
spark.sql.catalogImplementation                 in-memory
```

`defaultCatalog=glue` lets SQL refer to `raw.orders` instead of `glue.raw.orders`.

### `spark/.pyiceberg.yaml`

Points at the same catalog, so Spark, PyIceberg and Athena all see the same tables.

```yaml
catalog:
  glue:
    type: rest
    uri: http://floci:4566/iceberg
    warehouse: "000000000000"
    rest.sigv4-enabled: "true"
    rest.signing-name: glue
    rest.signing-region: us-east-1
    s3.endpoint: http://floci:4566
    s3.access-key-id: "000000000000"
    s3.secret-access-key: test
    s3.region: us-east-1
    s3.path-style-access: "true"
```

---

## 7. Source seeder pattern (`loadgen/`)

This is a one-shot container that creates the source systems **through AWS APIs** and fills
them with mock data. Replace its contents with your project's sources, but keep the
pattern.

- `Dockerfile`: `python:3.12-slim`, install requirements, `CMD ["python", "-u", "generate_load.py"]`
- `requirements.txt`: `boto3==1.35.36`, `faker==33.1.0`, `psycopg[binary]==3.2.3`

Behaviour to keep:

1. **Create RDS through the API**, tolerate "already exists", then poll until the
   instance is `available`:
   ```python
   rds = boto3.client("rds")
   try:
       rds.create_db_instance(DBInstanceIdentifier="mydb", Engine="postgres",
           DBInstanceClass="db.t3.micro", AllocatedStorage=20, DBName="mydb",
           MasterUsername="postgresuser", MasterUserPassword="postgrespw")
   except ClientError as e:
       if e.response["Error"]["Code"] not in ("DBInstanceAlreadyExists", "DBInstanceAlreadyExistsFault"):
           raise
   while (db := rds.describe_db_instances(DBInstanceIdentifier="mydb")["DBInstances"][0])["DBInstanceStatus"] != "available":
       time.sleep(2)
   endpoint = db["Endpoint"]   # {"Address": ..., "Port": ...}
   ```
2. **Retry the Postgres connection** for up to about 120 s after the instance reports available.
3. **Apply the schema from `bootstrap.sql`**, including a read-only ETL login
   (e.g. `etluser` with SELECT only).
4. **Skip seeding if the data already exists** (tables populated, bucket non-empty).
5. **Land event data in S3 as JSON Lines** under `yyyy/mm/dd/hh/` (the layout Firehose uses).
6. **Seed deliberate data-quality defects** (nulls, malformed values, negative
   numbers, inconsistent casing) so the transformation layer has something to fix.
7. Use a fixed random seed so the data is reproducible.

RDS is reachable **only on the Docker network**, at the address
`describe_db_instances` returns. You cannot reach it from the host.

---

## 8. Job conventions

- Run jobs with `spark-submit /home/iceberg/jobs/<job>.py`, either through
  `docker exec spark-iceberg ...` or as `!spark-submit ...` in a notebook.
- **Discover endpoints through the AWS API** instead of hard-coding them:
  ```python
  ep = boto3.client("rds").describe_db_instances(DBInstanceIdentifier="mydb")["DBInstances"][0]["Endpoint"]
  url = f"jdbc:postgresql://{ep['Address']}:{ep['Port']}/mydb"
  ```
- JDBC read: `spark.read.format("jdbc").option("driver","org.postgresql.Driver").option("url",url).option("dbtable",t).option("user",u).option("password",p).load()`
- Raw S3 read: `spark.read.schema(SCHEMA).option("recursiveFileLookup","true").json("s3a://bucket/")`.
  Declare the schema so Spark skips inference and parses timestamps.
- Write modes used:
  - full refresh: `df.writeTo("raw.t").overwrite(lit(True))` (the old data stays as a snapshot)
  - partition replace: `df.writeTo("staging.t").overwritePartitions()`
  - first-time create: `df.writeTo("raw.t").using("iceberg").createOrReplace()`
- Namespaces: `CREATE DATABASE IF NOT EXISTS raw LOCATION 's3://warehouse/raw'`.

---

## 9. Known Floci limits

| Limit | Workaround |
|---|---|
| Athena runs on DuckDB, not Trino; exotic Trino SQL may differ | Keep Athena SQL to ordinary SELECT/INSERT/UPDATE/DELETE/MERGE |
| Athena: no `CREATE TABLE AS ... table_type='ICEBERG'`, no `OPTIMIZE` | Create and transform tables with Spark |
| Spark metadata tables (`db.tbl.snapshots`) fail | `load_catalog('glue').load_table('db.tbl').inspect.snapshots()` in PyIceberg |
| Glue `CREATE TABLE` fails in a database with no location | Always give a `LOCATION` / `LocationUri` |
| RDS is reachable only inside the Docker network | Run anything that reads RDS in a container on `lakehouse_net` |
| Console sidecar binds host port 4500 | Don't publish 4500 on any container; open `http://localhost:4566/_floci/ui` |
| Floci image has no AWS CLI or curl | Run bootstrap from another container; don't write curl healthchecks |

State: `FLOCI_STORAGE_MODE=hybrid` survives `docker compose restart`. For a full
reset, run `docker compose down -v`.

---

## 10. Adapting for ELT

The original project does ETL-style work: Spark transforms the data between bronze and silver. For ELT:

1. **Extract + Load:** keep the loaders thin. Copy sources into a `raw` layer
   as they are: same columns, explicit types only, no business logic. Add a load
   timestamp column (`_loaded_at`) if useful.
2. **Transform inside the lakehouse with SQL:** build `staging` → `marts`
   models on top of `raw`. Recommended engine: **dbt with the `dbt-spark`
   adapter** (Thrift server or `session` method inside the Spark container). Spark
   SQL scripts also work. Avoid `dbt-athena` here: Floci's Athena is
   DuckDB-backed and lacks Iceberg CTAS.
3. **Keep unchanged:** the Floci service block, the 12-digit credentials, the catalog
   config (Sections 5–6), the idempotent bootstrap, and the base-plus-overlay Compose layout.
4. **Replace:** `loadgen/` with your sources, and the database names in the bootstrap
   (`raw`, `staging`, `marts`).
5. **Optional orchestration:** add an Airflow or Dagster service in the overlay.
   Give it the five `AWS_*` env vars (endpoint `http://floci:4566`), the
   `lakehouse_net` network, and `depends_on: floci: condition: service_healthy`.
   Have it trigger `spark-submit` / `dbt run` in the Spark container. A
   Makefile is a simpler alternative.

### Rebuild checklist

- [ ] Floci pinned, Docker socket mounted, only port 4566 published
- [ ] 12-digit access key everywhere; `warehouse` = the same 12 digits
- [ ] `AWS_ENDPOINT_URL=http://floci:4566` in every container; `localhost` on the host
- [ ] Spark image has the Iceberg runtime, AWS bundle, hadoop-aws, AWS SDK v1 bundle, JDBC driver, at the versions in Section 5
- [ ] `spark-defaults.conf` and `.pyiceberg.yaml` point at the same Glue REST catalog with SigV4
- [ ] Bootstrap is idempotent and creates the buckets and Glue databases with `LocationUri`
- [ ] Seeder creates sources through AWS APIs, waits until they're available, and is safe to rerun
- [ ] Jobs discover endpoints through the AWS API
- [ ] Smoke test: `aws s3 ls`, `aws glue get-databases`, create and insert one Iceberg table in Spark, read it in PyIceberg, query it in Athena
