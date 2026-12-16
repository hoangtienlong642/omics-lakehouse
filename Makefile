

TOOLS = docker compose run --rm tools

up: env trino-secrets
	docker compose up -d --wait postgres
	docker compose up -d
	@echo "waiting for RustFS and Polaris..."
	@for i in $$(seq 1 60); do \
	  curl -sf -o /dev/null http://localhost:8182/q/health/ready && curl -s -o /dev/null http://localhost:9000/ && exit 0; \
	  sleep 2; done; echo "services not ready"; docker compose ps; exit 1

down:
	docker compose down

# Build Gold QC one project at a time, then the shared cohort models.
# PROJECTS="TCGA-CHOL TCGA-BRCA" limits the build; empty discovers all Silver projects.
.PHONY: gold
gold:
	python3 scripts/build_gold.py
