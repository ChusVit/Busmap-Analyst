DOCKER_ENV := PATH="/Applications/Docker.app/Contents/Resources/bin:$$PATH"
DOCKER := $(DOCKER_ENV) /Applications/Docker.app/Contents/Resources/bin/docker

.PHONY: up up-full down logs test sample-data local-backend

# Start Demo Stack (Postgres + Redis + Kafka + FastAPI Backend + React Frontend)
up:
	$(DOCKER) compose up --build -d
	@echo "=============================================================="
	@echo " HCMC Live Traffic Platform is running!"
	@echo " - Web UI (Google Maps Style): http://localhost:3000"
	@echo " - Backend API Docs (Swagger): http://localhost:8000/docs"
	@echo "=============================================================="

# Start Full Big Data Stack (adds Spark Master/Worker + Kafka UI)
up-full:
	$(DOCKER) compose --profile bigdata up --build -d
	@echo "=============================================================="
	@echo " Full Big Data Stack is running!"
	@echo " - Web UI:     http://localhost:3000"
	@echo " - API Docs:   http://localhost:8000/docs"
	@echo " - Spark UI:   http://localhost:8080"
	@echo " - Kafka UI:   http://localhost:8085"
	@echo "=============================================================="

down:
	$(DOCKER) compose --profile bigdata down -v

logs:
	$(DOCKER) compose logs -f backend frontend

sample-data:
	python3 data/sample/generate_sample_gps.py

test:
	cd backend && pytest -v

local-backend:
	cd backend && uvicorn app.main:app --reload --host 0.0.0.0 --port 8000
