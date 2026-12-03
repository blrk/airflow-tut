#!/usr/bin/env bash
set -e

# Create and activate a Python virtual environment
python3 -m venv .venv
source .venv/bin/activate

# Install the dependencies
pip install --upgrade setuptools wheel pandas graphviz apache-airflow-providers-postgres

# Create postgres db container (if not already running)
docker run -d --name airflow-postgres \
  -e POSTGRES_PASSWORD='p@ssword!@123' \
  -p 5432:5432 \
  postgres:19.0

# Create dummyuserapi container (if not already running)
docker run -d --name dummyuserapi \
  -p 5000:5000 \
  blrk/dummyuserapi:1.0.0

# Set up Airflow folder and download docker-compose.yaml first
mkdir -p airflow
cd airflow
wget -O docker-compose.yaml https://raw.githubusercontent.com/blrk/airflow-tut/refs/heads/main/99-setup/docker-compose.yaml
mkdir -p ./dags ./logs ./plugins ./config ./outputs

# Generate Fernet token and write to ./airflow/.env
FERNET_KEY=$(python3 -c "import base64, os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())")
cat <<EOF > .env
FERNET_KEY=${FERNET_KEY}
AIRFLOW__CORE__FERNET_KEY=${FERNET_KEY}
AIRFLOW_UID=$(id -u)
EOF

# Initialize and start Airflow
docker compose up airflow-init
docker compose up -d