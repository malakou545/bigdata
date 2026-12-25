# Makefile — plateforme AML (architecture Kappa, medaillon Bronze/Silver/Gold)
# Usage : make <cible>   (PROFIL=dev|full, defaut full)

PROFIL ?= full
COMPOSE = docker compose
SPARK_CTR = aml-bigdata-spark-1
JOBS = /opt/aml/jobs

.PHONY: help dev up full down logs ps spark-job demo test lint clean

help: ## Ce menu
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-12s %s\n", $$1, $$2}'

dev: ## Demarre la stack en profil developpement (volume reduit)
	$(COMPOSE) --profile dev up -d

full: ## Demarre la stack complete (catalogue Marquez inclus via profil catalog)
	$(COMPOSE) up -d
	$(COMPOSE) --profile catalog up -d

up: $(PROFIL) ## Alias de dev/full

down: ## Arrete tous les conteneurs (volumes conserves)
	$(COMPOSE) --profile catalog down

logs: ## Suit les logs de tous les services
	$(COMPOSE) logs -f

ps: ## Etat des conteneurs
	$(COMPOSE) ps

spark-job: ## Usage : make spark-job JOB=silver [ARGS="--x"]
	@test -n "$(JOB)" || (echo "JOB requis, ex: make spark-job JOB=gold" && exit 1)
	docker exec $(SPARK_CTR) /opt/spark/bin/spark-submit \
		--master local[*] --conf spark.sql.shuffle.partitions=8 \
		$(JOBS)/$(JOB).py $(ARGS)

demo: ## Scenario de demonstration guide (voir docs/demo.md)
	@echo "Voir docs/demo.md pour le scenario pas-a-pas."
	@echo "Resume : make full -> producer -> silver -> gx -> gold -> ml -> Metabase :8088 / Grafana :3000 / Marquez :3001"

test: ## Tests unitaires rapides (sans Docker)
	python -m pytest tests/ -q

lint: ## Verification syntaxe de tous les jobs Spark/Python
	python -m compileall -q spark/jobs python airflow/dags metabase

clean: ## Nettoie les caches Python (NE touche PAS aux volumes Docker)
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
