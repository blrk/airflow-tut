#!/usr/bin/env bash
set -e

# Create and activate a Python virtual environment
python3 -m venv .venv
source .venv/bin/activate

# Install the dependencies
pip install --upgrade setuptools wheel pandas graphviz apache-airflow-providers-postgres

# Create postgres db container (if not already running)
docker run -d --name db \
  -e POSTGRES_PASSWORD='p@ssword!@123' \
  -p 5432:5432 \
  postgres:19.0

# Create dummyuserapi container (if not already running)
docker run -d --name dummyuserapi \
  -p 5000:5000 \
  blrk/dummyuserapi:1.0.0

