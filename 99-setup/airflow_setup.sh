
# Create and activate a Python virtual environment
python3 -m venv .venv
source .venv/bin/activate

# Install the dependencies
pip install --upgrade setuptools wheel pandas graphviz apache-airflow-providers-postgres

# generate fernet token
cd airflow
FERNET_KEY=$(python3 -c "import base64, os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())")
cat <<EOF > .env
FERNET_KEY=${FERNET_KEY}
AIRFLOW_UID=$(id -u)
EOF
cd ..

# Create postgres db container
docker run -d --name airflow-postgres -e POSTGRES_PASSWORD='p@ssword!@123' -p 5432:5432 postgres:19.0

# Create dummyuserapi 
docker run -d --name dummyuserapi -p 5000:5000 blrk/dummyuserapi:1.0.0

# Run airflow using docker
Run airflow using docker
mkdir airflow
cd airflow 
wget https://raw.githubusercontent.com/blrk/airflow-tut/refs/heads/main/99-setup/docker-compose.yaml
mkdir -p ./dags ./logs ./plugins ./config ./outputs
docker compose up airflow-init
docker compose up -d





