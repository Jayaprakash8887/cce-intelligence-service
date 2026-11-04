# Deployment Guide

## Infrastructure dependencies

- **Shared Postgres (`ccedb`)** — this service's only datastore. Needs its own Flyway-migrated schema (auto-created on startup, `V1__notification_tracker.sql`) plus a **read-only grant on `collector-service`'s `inbound_event_log` table** (not owned by this service — see data-dictionary.md).
- **SMTP** — any standard SMTP provider. Gmail with an App Password works for non-production testing; a real deployment should use whatever transactional-email provider the platform already trusts. **The authenticated account must be allowed to send as itself** — `EmailDispatcher` sets `From` to `SPRING_MAIL_USERNAME` (api-reference.md), which is always true for the account's own mailbox, but confirm before deploying against a provider that enforces `Send As` restrictions (Office365 rejected the previous unset-From behavior outright with `554 5.2.252 SendAsDenied`).
- No Kafka dependency, no ClickHouse dependency, no dependency on `data-pipeline`'s CDC — deliberately, see architecture-overview.md.

## Environment variables (production shape)

| Variable | Notes |
|---|---|
| `DB_HOST`, `DB_PORT`, `DB_NAME`, `DB_USERNAME`, `DB_PASSWORD` | Shared `ccedb` connection |
| `SPRING_MAIL_HOST`, `SPRING_MAIL_PORT`, `SPRING_MAIL_USERNAME`, `SPRING_MAIL_PASSWORD` | SMTP |
| `ALERT_EMAIL_TIER1`, `ALERT_EMAIL_TIER2`, `ALERT_EMAIL_TIER3` | Real tier recipient addresses in production, named by tier position rather than by whoever currently holds it — **in this branch, all three currently point at one test address for verification, not the real distribution list; update before this goes anywhere near production traffic.** Required, no default — missing one fails startup. |
| `ALERT_NAME_TIER1`, `ALERT_NAME_TIER2`, `ALERT_NAME_TIER3` | Recipient names shown in the email greeting/body — parameterized alongside the addresses, and named the same tier-position way, so a name *or role* change is a config update, never a template edit (see api-reference.md). Also required, no default. |
| `CCE_OPSALERT_TIER1_THRESHOLD_MINUTES`, `_TIER2_`, `_TIER3_` | Minutes before each tier fires. Required, no default (same philosophy as the recipients above, not the subject/cc below) — missing one fails startup with a precise error naming the exact property, value, and YAML line (Spring's own numeric binding does this for free, no custom validation code needed; see api-reference.md) |
| `CCE_OPSALERT_TIER1_CC`, `_TIER2_`, `_TIER3_` | Optional — all three default to no Cc; set one explicitly to add recipients for that tier |
| `CCE_OPSALERT_POLL_INTERVAL_MS` | Defaults to `300000` (5 minutes) |
| `CCE_OPSALERT_TIER1_SUBJECT`, `_TIER2_`, `_TIER3_` | Optional — defaults to the current subject copy for each tier; set only to override |
| `CCE_OPSALERT_NOTIFICATIONS_ENABLED` | Fully-silent kill switch, default `true`. Set to `false` to skip the scheduled tick entirely — no evaluation, no tracker state, nothing dispatched (api-reference.md, "Operational controls"). Not the same as a "mute but keep watching" switch — nothing that happens while it's off is caught up on once it's back on. |
| `CCE_OPSALERT_REPEAT_INTERVAL_MINUTES` | Optional, default `1440` (24h — on by default, not off). Keeps resending the last tier's email every that-many minutes, measured from whichever send most recently happened, until the incident resolves — resends daily starting the day after the last tier first fired at the default. Set `<= 0` explicitly to disable repeating instead. See api-reference.md's "Operational controls". |

Never bake real SMTP credentials or recipient addresses into a committed YAML file — inject via the deployment platform's secret mechanism (Kubernetes `Secret` / `deploy-scripts`' existing `cce-secrets` pattern), matching how every other credential in this platform is handled.

### Adding or removing a recipient on an already-deployed instance

`ALERT_EMAIL_TIER1`/`_TIER2`/`_TIER3` (the `to`) and `CCE_OPSALERT_TIER1_CC`/`_TIER2_`/`_TIER3_` (the `cc`) each accept one address **or** a comma-separated list (`a@x.com,b@x.com`) — see api-reference.md. So the actual operator workflow is:

1. Update the value in wherever the secret is sourced from (Infisical, the k8s `Secret`, `.env` — not the tracked `application.yml`).
2. Restart the pod(s) so the new env var value is picked up — Spring reads env vars at startup, not on a live reload, so this is a rollout restart (`kubectl rollout restart deployment/cce-intelligence-service`), not a rebuild or a code deploy. No YAML file in this repo needs editing, and no new image needs building.

If the value is malformed (a stray comma, a typo), the pod fails to start with a clear error naming the exact bad value (`TierConfig`'s startup validation, api-reference.md) rather than starting and silently failing every send afterward — so a bad edit is caught by the restart itself, not discovered later from a missing email.

`CCE_OPSALERT_TIERn_CC` has the same default for every tier — empty, no Cc. There's no built-in escalation chain to be aware of: if tier 2's email should also reach tier 1's recipient, that address needs to be in `CCE_OPSALERT_TIER2_CC` explicitly, same as configuring any other recipient.

## Concurrency / autoscaling implications

If this service runs behind a Kubernetes `HorizontalPodAutoscaler` (as several services on this platform already do — `cce-collector-service`, `cce-compliance-service`, `cce-intelligence-service`'s own prod config, and `cce-insights-service` all have HPAs in `deploy-scripts/k8s/overlays/prod/cce-hpas.yaml`), the row-locking design (flow-diagrams.md) is what makes multiple replicas safe — every pod polls independently, and Postgres row locks prevent duplicate sends. No leader-election component is required, but the mail sender's connection/read timeout **must** be bounded (see below) since a hung SMTP call holds a database connection and row lock for its duration.

## `deploy-scripts` wiring (done — noted here for what to check if it ever drifts)

This service's env vars (SMTP, `ALERT_EMAIL_*`/`ALERT_NAME_*`, thresholds, Cc, `CCE_OPSALERT_NOTIFICATIONS_ENABLED`) are wired in `deploy-scripts`' `k8s/base/services/cce-intelligence-service.yaml` and both `k8s/overlays/{uat,prod}/kustomization.yaml`, sourced from Infisical. `spring.mail.properties.mail.smtp.connectiontimeout`/`.timeout`/`.writetimeout` are set directly in this repo's `application.yml`, not deploy-scripts — they're load-bearing for the row-lock design (flow-diagrams.md has the worked example), so they're not meant to vary per environment.

The one thing that's genuinely external to this repo and still worth confirming per-environment: a read-only Postgres grant for this service's DB user on `collector-service`'s `inbound_event_log` table (a one-line `GRANT SELECT` in whatever DB-provisioning script/migration owns cross-service grants). Without it, `IngestionGapEvaluator` fails its query every tick rather than failing to start — the service still comes up, it just never reports anything but errors.

## Health checks

`GET /actuator/health` reflects Postgres connectivity, **not** SMTP reachability — the mail health indicator is explicitly disabled (`management.health.mail.enabled: false`, api-reference.md's "Observability surface"), because it was found live in UAT to take an otherwise-healthy pod down on a slow Office365 connection check that ran on every single probe hit. A deployment probe pointed at `/actuator/health` is sufficient — there's no separate readiness concern specific to the ops-alerting logic itself (it degrades gracefully: if the DB is briefly unreachable, a tick simply fails and retries on the next scheduled run; if SMTP is briefly unreachable, a dispatch attempt fails, the tracker rolls back, and the same tier retries next tick — see flow-diagrams.md step 5 — none of which should ever be a reason to restart the pod).


---

<!-- Merged from branch demo (2.0 delivery pipeline). TODO: consolidate with the RI-63 sections above. -->

# Deployment Guide

> **CCE Intelligence Service** — Production deployment reference  
> **Version**: 1.0.0 | **Port**: 8085 | **Base Image**: eclipse-temurin:21-jre-alpine

---

## 1. Prerequisites

| Dependency | Version | Notes |
|-----------|---------|-------|
| PostgreSQL | 16+ | Shared `ccedb` database (port 5433) |
| Apache Kafka | 3.7+ | KRaft mode, 25 partitions on `cce.intelligence.triggers` |
| CCE Compliance Service | 1.0.0+ | Must have run Flyway to create `protocol_definition` table |
| JDK (build only) | 21 LTS | Not needed at runtime (JRE in container) |

---

## 2. Build

### 2.1 JAR

```bash
./gradlew build -x test --no-daemon
# Output: build/libs/cce-intelligence-service-1.0.0-SNAPSHOT.jar
```

### 2.2 Docker Image

```bash
docker build -t cce-intelligence-service:1.0.0 .
```

### 2.3 Verify Image

```bash
docker run --rm cce-intelligence-service:1.0.0 java -version
# Expected: openjdk 21.x.x
```

---

## 3. Configuration

All configuration is via environment variables. No config files need to be mounted.

### 3.1 Required Variables

| Variable | Description | Example |
|----------|-------------|---------|
| `DB_HOST` | PostgreSQL hostname | `cce-postgres.internal` |
| `DB_PORT` | PostgreSQL port | `5433` |
| `DB_NAME` | Database name | `ccedb` |
| `DB_USERNAME` | Database user | `cce_user` |
| `DB_PASSWORD` | Database password | *(secret)* |
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka broker addresses | `kafka-1:9092,kafka-2:9092` |

### 3.2 Optional Tuning

| Variable | Default | Description |
|----------|---------|-------------|
| `SERVER_PORT` | `8085` | Application HTTP port |
| `WEBHOOK_CONNECT_TIMEOUT_MS` | `5000` | Webhook connection timeout (ms) |
| `WEBHOOK_READ_TIMEOUT_MS` | `10000` | Webhook read timeout (ms) |
| `WEBHOOK_RETRY_ATTEMPTS` | `3` | Max webhook retry attempts |
| `WEBHOOK_RETRY_INTERVAL_MS` | `2000` | Delay between retries (ms) |
| `DB_POOL_SIZE` | `10` | HikariCP max pool size |

### 3.3 JVM Tuning

Set via `JAVA_OPTS` environment variable (defaults in Dockerfile):

```
-XX:+UseContainerSupport -XX:MaxRAMPercentage=75.0 -XX:+UseG1GC -XX:+ExitOnOutOfMemoryError
```

Override for production with more memory:

```bash
JAVA_OPTS="-XX:+UseContainerSupport -XX:MaxRAMPercentage=80.0 -XX:+UseG1GC -XX:+ExitOnOutOfMemoryError -Xlog:gc*:file=/tmp/gc.log"
```

---

## 4. Deployment

### 4.1 Docker Run

```bash
docker run -d \
  --name cce-intelligence-service \
  --restart unless-stopped \
  -p 8085:8085 \
  -e DB_HOST=cce-postgres.internal \
  -e DB_PORT=5433 \
  -e DB_NAME=ccedb \
  -e DB_USERNAME=cce_user \
  -e DB_PASSWORD=<secret> \
  -e KAFKA_BOOTSTRAP_SERVERS=kafka-1:9092,kafka-2:9092 \
  cce-intelligence-service:1.0.0
```

### 4.2 Kubernetes

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: cce-intelligence-service
  labels:
    app: cce-intelligence-service
spec:
  replicas: 2
  selector:
    matchLabels:
      app: cce-intelligence-service
  template:
    metadata:
      labels:
        app: cce-intelligence-service
      annotations:
        prometheus.io/scrape: "true"
        prometheus.io/port: "8085"
        prometheus.io/path: "/actuator/prometheus"
    spec:
      containers:
        - name: cce-intelligence-service
          image: cce-intelligence-service:1.0.0
          ports:
            - containerPort: 8085
              name: http
          env:
            - name: DB_HOST
              value: "cce-postgres.internal"
            - name: DB_PORT
              value: "5433"
            - name: DB_NAME
              value: "ccedb"
            - name: DB_USERNAME
              valueFrom:
                secretKeyRef:
                  name: cce-db-credentials
                  key: username
            - name: DB_PASSWORD
              valueFrom:
                secretKeyRef:
                  name: cce-db-credentials
                  key: password
            - name: KAFKA_BOOTSTRAP_SERVERS
              value: "kafka-headless:9092"
          resources:
            requests:
              cpu: 250m
              memory: 512Mi
            limits:
              cpu: "1"
              memory: 1Gi
          readinessProbe:
            httpGet:
              path: /actuator/health/readiness
              port: 8085
            initialDelaySeconds: 30
            periodSeconds: 10
          livenessProbe:
            httpGet:
              path: /actuator/health/liveness
              port: 8085
            initialDelaySeconds: 60
            periodSeconds: 30
          startupProbe:
            httpGet:
              path: /actuator/health
              port: 8085
            initialDelaySeconds: 10
            periodSeconds: 5
            failureThreshold: 20
---
apiVersion: v1
kind: Service
metadata:
  name: cce-intelligence-service
spec:
  selector:
    app: cce-intelligence-service
  ports:
    - port: 8085
      targetPort: 8085
      name: http
  type: ClusterIP
```

---

## 5. Database Migrations

Flyway runs automatically on startup. No manual migration steps required.

**Startup order constraint:** No cross-service FK dependencies. The Intelligence Service is fully self-contained — the fat event design means no Compliance Service tables are referenced.

To verify migration status:
```bash
# Connect to PostgreSQL and check flyway history
psql -h $DB_HOST -p $DB_PORT -U $DB_USERNAME -d $DB_NAME \
  -c "SELECT * FROM flyway_schema_history ORDER BY installed_rank;"
```

---

## 6. Health Checks

| Endpoint | Purpose | Expected Response |
|----------|---------|-------------------|
| `GET /actuator/health` | Overall health | `{"status":"UP"}` |
| `GET /actuator/health/readiness` | Ready to accept traffic | `{"status":"UP"}` |
| `GET /actuator/health/liveness` | Process alive | `{"status":"UP"}` |

Health includes component checks for: `db` (PostgreSQL), `kafka` (broker connectivity), `diskSpace`.

---

## 7. Monitoring

### 7.1 Prometheus Metrics

Scrape endpoint: `GET /actuator/prometheus`

Key application metrics:

| Metric | Type | Description |
|--------|------|-------------|
| `cce_intelligence_triggers_received_total` | Counter | Trigger events consumed |
| `cce_intelligence_deliveries_dispatched_total` | Counter | Webhook deliveries attempted |
| `cce_intelligence_deliveries_delivered_total` | Counter | Successful deliveries |
| `cce_intelligence_deliveries_failed_total` | Counter | Failed deliveries |
| `cce_intelligence_webhook_duration_seconds` | Timer | Webhook response latency |
| `cce_intelligence_destinations_active` | Gauge | Active destination-adaptor mappings |
| `cce_intelligence_consumer_errors_total` | Counter | Consumer processing errors |

### 7.2 Alerting Recommendations

| Alert | Condition | Severity |
|-------|-----------|----------|
| High failure rate | `deliveries_failed / deliveries_dispatched > 0.1` over 5min | Critical |
| Consumer lag | Kafka consumer group lag > 1000 | Warning |
| Webhook latency | P99 `webhook_duration > 10s` | Warning |
| Service down | Health check failing for 2min | Critical |

---

## 8. Scaling

| Dimension | Strategy | Notes |
|-----------|----------|-------|
| Horizontal | Add replicas | Kafka consumer group auto-rebalances (25 partitions) |
| Vertical | Increase memory | Adjust `MaxRAMPercentage` or pod resource limits |
| DB connections | `DB_POOL_SIZE` per instance | Total connections = replicas × pool size |
| Kafka throughput | Increase `concurrency` (default: 3) | Listener threads per instance |

**Recommended production sizing:**
- 2–3 replicas for HA
- 1 CPU / 1Gi memory per replica
- 10 DB connections per replica (30 total for 3 replicas)

---

## 9. Rollback

The service uses Flyway with `baseline-on-migrate=true`. Rollback strategy:

1. **Application rollback:** Deploy the previous container image version. Flyway will validate (not re-run) existing migrations.
2. **Schema rollback:** Only needed if a migration was destructive. Write a compensating `V<next>__rollback_*.sql` migration.
3. **Zero-downtime deployments:** Use rolling update strategy (Kubernetes default). Old and new versions can coexist — schema changes are additive only.

---

## 10. Security Checklist

- [ ] `DB_PASSWORD` stored in secrets manager (not in env files or source control)
- [ ] Receiver Adaptor `config.authValue` encrypted at rest (pgcrypto or app-level)
- [ ] Container runs as non-root user (`cce`, UID 1001)
- [ ] Network policy restricts egress to known webhook endpoints
- [ ] Actuator endpoints restricted to internal network (via Gateway or network policy)
- [ ] Kafka connection uses SASL/SSL in production
- [ ] Image scanned for CVEs before deployment
