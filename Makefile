.PHONY: install test lint airflow-up airflow-down terraform-fmt

install:
	python -m pip install -r requirements-dev.txt

test:
	pytest -q

lint:
	ruff check ingestion spark/jobs tests airflow/dags

airflow-up:
	cp -n .env.example .env || true
	docker compose up --build -d

airflow-down:
	docker compose down

terraform-fmt:
	terraform -chdir=infra/terraform fmt -recursive
