# Smart Logistics and Supply Chain Analytics System using Apache Spark

A big data analytics platform designed to ingest, process, transform, and analyze supply chain data. The system utilizes **Apache Spark (PySpark)** for large-scale data processing, **Docker** for containerization, **Kubernetes** for cluster orchestration, and **GitHub Actions** for CI/CD automation.

---

## 🛠️ Technology Stack & Architecture

- **Core Engine:** Apache Spark 3.4.0 (PySpark)
- **Programming Language:** Python 3.9
- **Containerization:** Docker
- **Orchestration:** Kubernetes (Minikube-ready)
- **DevOps CI/CD:** GitHub Actions
- **Machine Learning:** Spark MLlib (Logistic Regression)

### System Workflow
```
[ supply_chain_data.csv ] (Dataset Ingestion)
          │
          ▼
    [ PySpark Engine ]
   ┌──────┴──────────────────────────────────────┐
   ▼                                             ▼
[ RDD & Spark SQL Operations ]        [ MLlib Delay Predictor ]
   │                                             │
   ├─► Delivery Performance                      ├─► VectorAssembler Features
   ├─► Warehouse Stock Levels                    ├─► Logistic Regression Model
   └─► Fuel & Transport Costs                    └─► Delay Classification (71% Acc)
          │
          ▼
[ ETL Parquet Export ] ──► [ Local Storage / K8s PV ]
```

---

## 📂 Repository Directory Structure

```
.
├── CaseStudy.ipynb          # Jupyter Notebook containing Q1-Q7 interactive code
├── main.py                  # Standalone PySpark application (Production-ready)
├── supply_chain_data.csv    # Source logistics dataset
├── Dockerfile               # Container build configuration
├── k8s/                     # Kubernetes deployment configurations
│   ├── k8s-deployment.yaml  # Spark Master & Worker pods
│   ├── k8s-service.yaml     # ClusterIP & NodePort service definitions
│   └── k8s-job.yaml         # Job runner for the Spark application
├── .github/                 # GitHub repository configurations
│   └── workflows/
│       └── ci-cd.yml        # CI/CD pipeline definition (GitHub Actions)
├── report.md                # Comprehensive analytics and model evaluation report
└── README.md                # General system documentation
```

---

## 🚀 Execution & Setup Guide

### 1. Local Execution (Standard PySpark)

**Prerequisites:**
- Python 3.8+
- Java 8 or 11 (required for Spark)
- Spark installed locally or via `pip install pyspark`

**Installation:**
```bash
pip install -r requirements.txt   # (pyspark, numpy, etc.)
```

**Running the Application:**
```bash
python3 main.py
```

---

### 2. Containerization (Docker)

We containerize our application using the official Spark base image to ensure identical runtime environments across dev, staging, and production.

**Build the Image:**
```bash
docker build -t spark-logistics-app:latest .
```

**Run the Containerized Spark Job:**
```bash
docker run --rm spark-logistics-app:latest
```

---

### 3. Orchestration & Deployment (Kubernetes)

We deploy a standalone Spark master/worker cluster on Kubernetes and submit our job to it.

**Start local cluster (Minikube):**
```bash
minikube start
```

**Apply Master/Worker Deployments and Services:**
```bash
kubectl apply -f k8s/k8s-deployment.yaml
kubectl apply -f k8s/k8s-service.yaml
```

**Verify Cluster Pods and Service Status:**
```bash
kubectl get pods
kubectl get svc spark-master-ui
```

**Run the PySpark analytics Job on the Cluster:**
```bash
kubectl apply -f k8s/k8s-job.yaml
```

**View Execution Logs & Results:**
```bash
kubectl logs job/spark-logistics-job
```

---

## 🔁 CI/CD DevOps Pipeline

The project implements automated builds, testing, and validations using **GitHub Actions**.

- **Workflow Trigger:** Triggers on any push or pull request to `main` / `master` branches.
- **Workflow Pipeline Steps:**
  1. **Code Quality:** Configures Python environment, installs `flake8` and `black`, and runs code quality linting.
  2. **Container Build Verification:** Verifies the Docker image compiles and packages successfully.
  3. **Kubernetes Validation:** Runs YAML syntax parsing against all k8s manifests to prevent cluster deploy failures.

---

## 📊 Analytics Results & Reports
For details about the Spark SQL analytics output tables, warehouse stock ratios, and the Logistic Regression evaluation, please read the complete **[Analytics Report](report.md)**.
