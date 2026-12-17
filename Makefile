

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
.PHONY: bootstrap-ml ml-inputs
bootstrap-ml:
	$(TOOLS) python -m infra.polaris.ensure_catalog
	$(TOOLS) python -m security.polaris_bootstrap

ml-inputs:
	$(TOOLS) bash scripts/build_batched.sh silver
	$(TOOLS) bash scripts/build_batched.sh gold_core
