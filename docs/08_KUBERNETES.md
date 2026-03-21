# 08 — Kubernetes Deployment (Helm)

## Architecture on Kubernetes

```
Kubernetes Cluster (namespace: dagster)
┌─────────────────────────────────────────────────────────────────┐
│                                                                   │
│  Deployment: dagster-webserver        Service: ClusterIP          │
│  ┌─────────────────────────┐         (expose via Ingress)        │
│  │   dagster-webserver     │                                      │
│  │   pod (1 replica)       │                                      │
│  └─────────────────────────┘                                      │
│                                                                   │
│  Deployment: dagster-daemon                                       │
│  ┌─────────────────────────┐                                      │
│  │   dagster-daemon        │  ← manages schedules + sensors       │
│  │   pod (1 replica)       │                                      │
│  └─────────────────────────┘                                      │
│                                                                   │
│  Deployment: dagster-test (user code)                             │
│  ┌─────────────────────────┐                                      │
│  │   your pipeline code    │  ← only this changes on deploy       │
│  │   gRPC server :4000     │                                      │
│  └─────────────────────────┘                                      │
│                                                                   │
│  Each pipeline RUN → K8s Job (ephemeral pod, auto-cleaned up)    │
│  ┌─────────────────────────┐                                      │
│  │  dagster-run-abc123     │  ← created per run, deleted on done  │
│  │  (K8sRunLauncher)       │                                      │
│  └─────────────────────────┘                                      │
│                                                                   │
│  StatefulSet: postgresql (or point to RDS)                        │
└─────────────────────────────────────────────────────────────────┘
```

**Key benefit vs Airflow on K8s:** Each pipeline run is an isolated K8s Job.
No shared worker pool, no resource contention, no "zombie" tasks.

---

## Prerequisites

```bash
# Install Helm
brew install helm

# Add Dagster Helm repo
helm repo add dagster https://dagster-io.github.io/helm
helm repo update

# Check available chart versions
helm search repo dagster/dagster --versions | head -10
```

---

## Deploy

### Step 1: Build and push your image

```bash
# Build
docker build -t your-registry/dagster-test:v1.0.0 .

# Push to your registry (DockerHub / ECR / GCR / ACR)
docker push your-registry/dagster-test:v1.0.0
```

### Step 2: Create namespace and secrets

```bash
kubectl create namespace dagster

# Production secrets (never commit these to git!)
kubectl create secret generic dagster-secrets \
  --namespace dagster \
  --from-literal=database-url="postgresql://user:pass@rds-host/dagster" \
  --from-literal=slack-webhook-url="https://hooks.slack.com/services/xxx"
```

### Step 3: Install the Helm chart

```bash
helm install dagster dagster/dagster \
  --namespace dagster \
  --values k8s/helm-values.yaml \
  --set "userDeployments.deployments[0].image.tag=v1.0.0"
```

### Step 4: Access the UI

```bash
# Port-forward (local access)
kubectl port-forward svc/dagster-dagster-webserver 3000:80 -n dagster
open http://localhost:3000

# Or set up an Ingress (see helm-values.yaml for commented example)
```

---

## File: `k8s/helm-values.yaml` walkthrough

```yaml
# Your pipeline code (the only image you build)
userDeployments:
  deployments:
    - name: dagster-test
      image:
        repository: "your-registry/dagster-test"
        tag: "v1.0.0"
      dagsterApiGrpcArgs: ["--module-name", "dagster_test"]
      port: 4000
      resources:
        requests: {cpu: "250m", memory: "512Mi"}
        limits:   {cpu: "1000m", memory: "1Gi"}

# Each run launches as a K8s Job
runLauncher:
  type: K8sRunLauncher
  config:
    k8sRunLauncher:
      jobNamespace: dagster
      resources:
        requests: {cpu: "500m", memory: "1Gi"}
        limits:   {cpu: "2000m", memory: "4Gi"}
```

---

## Updating your pipeline code

```bash
# 1. Build new image
docker build -t your-registry/dagster-test:v1.1.0 .
docker push your-registry/dagster-test:v1.1.0

# 2. Helm upgrade (only user code pod restarts — webserver/daemon stay up)
helm upgrade dagster dagster/dagster \
  --namespace dagster \
  --values k8s/helm-values.yaml \
  --set "userDeployments.deployments[0].image.tag=v1.1.0"

# 3. Verify rollout
kubectl rollout status deployment/dagster-dagster-test -n dagster
```

---

## Useful kubectl Commands

```bash
# See all dagster pods
kubectl get pods -n dagster

# Watch pod logs
kubectl logs -f deployment/dagster-dagster-webserver -n dagster
kubectl logs -f deployment/dagster-dagster-daemon -n dagster
kubectl logs -f deployment/dagster-dagster-test -n dagster

# See pipeline run pods (K8s Jobs)
kubectl get jobs -n dagster
kubectl logs job/dagster-run-<run-id> -n dagster

# Describe a failing pod
kubectl describe pod <pod-name> -n dagster

# Scale user code pods (for high-availability gRPC)
kubectl scale deployment dagster-dagster-test --replicas=2 -n dagster

# Uninstall
helm uninstall dagster -n dagster
kubectl delete namespace dagster
```

---

## Production Checklist

- [ ] Use a managed PostgreSQL (RDS / Cloud SQL / Azure DB) — not bundled postgres
- [ ] Store secrets in K8s Secrets or a secrets manager (Vault, AWS Secrets Manager)
- [ ] Set resource requests/limits for all deployments
- [ ] Configure Ingress with TLS and authentication (OAuth2 proxy)
- [ ] Set up log aggregation (Fluentd → Elasticsearch, or CloudWatch)
- [ ] Configure PodDisruptionBudgets for the webserver
- [ ] Set `imagePullPolicy: Always` for `latest` tags; use versioned tags in production
- [ ] Enable Horizontal Pod Autoscaling for the user code server if needed
- [ ] Configure `livenessProbe` and `readinessProbe` for the user code deployment
- [ ] Set up monitoring (Prometheus + Grafana, or Datadog)

---

## Comparison: Docker Compose vs Kubernetes

| Aspect | Docker Compose | Kubernetes (Helm) |
|--------|---------------|-------------------|
| Setup complexity | Low | Medium-High |
| Best for | Local dev, team demos | Production |
| Scaling | Manual | Auto (HPA) |
| Self-healing | No | Yes |
| Rolling updates | No | Yes |
| Secrets management | .env files | K8s Secrets / Vault |
| Run isolation | Shared container | Isolated K8s Job per run |

---

## Back to start: [README →](../README.md)
