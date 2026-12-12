# Apache Paimon + Flink 1.20 Hello World on Minikube

Hands-on streaming lakehouse playground running **Apache Flink 1.20.3** + **Apache Paimon 2.1.1** on **Minikube** via the **Flink Kubernetes Operator**, complete with a shared `PersistentVolumeClaim`, **Flink Web UI**, and **Flink SQL Gateway** for interactive queries in **DBeaver / DataGrip**.

Full walkthrough blog post: [Running an Apache Paimon Hello World App on Flink 1.20 and Minikube](https://loneshark99.github.io/flink/kubernetes/2026/12/12/Running-Apache-Paimon-Hello-World-On-Flink-And-Minikube.html)

## Project Structure

- `src/main/java/example/paimon/PaimonHelloWorldJob.java` — Flink Table API job that continuously generates events, aggregates counts, and upserts into Paimon primary-key table `paimon_cat.hello_db.greetings` (committing a new ACID snapshot every 10s). Also supports `--batch-only` for local Docker smoke testing.
- `paimon-deployment.yaml` — Shared `PersistentVolumeClaim` (`paimon-warehouse-pvc`), `FlinkDeployment` (`paimon-hello-world`), and `NodePort` service (`30081`) for the Flink Web UI.
- `sql-gateway-deployment.yaml` — Lightweight **Flink SQL Gateway** deployment mounted to `paimon-warehouse-pvc` with a persistent File Catalog Store and `NodePort` service (`30083`) for JDBC clients.
- `query-paimon.sql` — Sample SQL queries (latest primary-key state, `greetings$snapshots`, and Paimon time travel).
- `download-jars.sh` — Downloads the required Maven Central connector & JDBC driver JARs into `lib/` and `jdbc/` (kept out of Git via `.gitignore`).
- `Dockerfile` & `pom.xml` — Builds the `paimon-hello-world:1.0` image on top of `flink:1.20.3-scala_2.12-java17`.

## Quick Start

### 1. Download Connector & JDBC JARs
```bash
chmod +x download-jars.sh
./download-jars.sh
```

### 2. Build JAR & Docker Image
```bash
mvn -q package
docker build -t paimon-hello-world:1.0 .
```

*(Optional 5-second local smoke test before deploying to Kubernetes:)*
```bash
docker run --rm --entrypoint java paimon-hello-world:1.0 \
  --add-opens=java.base/java.lang=ALL-UNNAMED \
  --add-opens=java.base/java.util=ALL-UNNAMED \
  --add-opens=java.base/java.nio=ALL-UNNAMED \
  -cp "/opt/flink/lib/*:/opt/flink/usrlib/*" \
  example.paimon.PaimonHelloWorldJob file:///tmp/test-paimon --batch-only
```

### 3. Deploy to Minikube
*(Assumes `minikube` is running with `flink-kubernetes-operator` and `serviceAccount: flink` in `default`; recommend ≥ 6 GiB RAM for Minikube.)*
```bash
minikube image load paimon-hello-world:1.0
kubectl apply -f paimon-deployment.yaml
kubectl apply -f sql-gateway-deployment.yaml
```

### 4. Access Flink Web UI & DBeaver
- **Flink Web UI:** `http://$(minikube ip):30081`
- **Flink SQL Gateway (DBeaver / DataGrip):**
  - **Driver Class:** `org.apache.flink.table.jdbc.FlinkDriver`
  - **Driver Libraries:** Add all 3 JARs from `./jdbc/` (`flink-sql-jdbc-driver-bundle-1.20.3.jar`, `slf4j-api-1.7.36.jar`, `slf4j-simple-1.7.36.jar`)
  - **JDBC URL:** `jdbc:flink://<minikube-ip>:30083`

Register the Paimon catalog once in your SQL Editor (persisted automatically across sessions via File Catalog Store):
```sql
CREATE CATALOG IF NOT EXISTS paimon_cat WITH (
  'type' = 'paimon',
  'warehouse' = 'file:///opt/flink/paimon-warehouse'
);

USE CATALOG paimon_cat;
USE hello_db;

SELECT * FROM greetings ORDER BY greeting_id;
SELECT snapshot_id, commit_kind, total_record_count FROM `greetings$snapshots` ORDER BY snapshot_id DESC LIMIT 10;
SELECT * FROM greetings /*+ OPTIONS('scan.snapshot-id'='1') */ ORDER BY greeting_id;
```

### 5. Cleanup
```bash
kubectl delete -f sql-gateway-deployment.yaml
kubectl delete -f paimon-deployment.yaml
```
