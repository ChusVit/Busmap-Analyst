VENV_PY := .venv/bin/python
JAVA17_HOME := /opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home
DAY ?= 2025-04-27
START_HOUR ?= 7
END_HOUR ?= 10
SPEED ?= 120
REPLAY_TOPIC ?= bus-gps-live-$(DAY)

.PHONY: up down test replay local-backend local-frontend audit dist

# Start local serving stack (Postgres + Kafka + FastAPI Backend :8000 + Vite Frontend :3000)
up:
	@brew services start postgresql@16 >/dev/null 2>&1 || true
	@brew services start kafka >/dev/null 2>&1 || true
	@mkdir -p /tmp/hcmc_platform_logs
	@PYTHONPATH=backend nohup $(VENV_PY) -m uvicorn app.main:app --host 0.0.0.0 --port 8000 < /dev/null > /tmp/hcmc_platform_logs/backend.log 2>&1 & echo $$! > /tmp/hcmc_platform_logs/backend.pid
	@nohup env PATH="/opt/homebrew/bin:$$PATH" npm --prefix frontend run dev -- --host 0.0.0.0 --port 3000 < /dev/null > /tmp/hcmc_platform_logs/frontend.log 2>&1 & echo $$! > /tmp/hcmc_platform_logs/frontend.pid
	@sleep 2
	@echo "=============================================================="
	@echo " HCMC Traffic Analytics Platform (CO5135) is running!"
	@echo " - Web UI (MapLibre): http://localhost:3000"
	@echo " - Backend API Docs : http://localhost:8000/docs"
	@echo " - Logs             : /tmp/hcmc_platform_logs/{backend,frontend}.log"
	@echo "=============================================================="

down:
	@if [ -f /tmp/hcmc_platform_logs/backend.pid ]; then kill $$(cat /tmp/hcmc_platform_logs/backend.pid) 2>/dev/null || true; rm -f /tmp/hcmc_platform_logs/backend.pid; fi
	@if [ -f /tmp/hcmc_platform_logs/frontend.pid ]; then kill $$(cat /tmp/hcmc_platform_logs/frontend.pid) 2>/dev/null || true; rm -f /tmp/hcmc_platform_logs/frontend.pid; fi
	@echo "Stopped backend and frontend."

# Replay a verified day from data/lake/pings -> Kafka -> Spark Structured Streaming -> PostgreSQL live_cell_state
replay:
	@/opt/homebrew/opt/postgresql@16/bin/psql -h localhost -d hcmc_traffic -v ON_ERROR_STOP=1 -c "TRUNCATE TABLE live_cell_state;" >/dev/null
	@/opt/homebrew/opt/kafka/bin/kafka-topics --bootstrap-server localhost:9092 --delete --topic $(REPLAY_TOPIC) --if-exists >/dev/null 2>&1 || true
	@sleep 2
	@/opt/homebrew/opt/kafka/bin/kafka-topics --bootstrap-server localhost:9092 --create --topic $(REPLAY_TOPIC) --partitions 4 --replication-factor 1 --if-not-exists >/dev/null 2>&1 || true
	@rm -rf /tmp/hcmc_spark_ckpt_live_demo_$(DAY)
	@echo "[make replay] Starting Spark Speed Layer + Kafka Producer for DAY=$(DAY) ($(START_HOUR):00-$(END_HOUR):00 ICT @ $(SPEED)x)..."
	@caffeinate -i env JAVA_HOME=$(JAVA17_HOME) PATH="$(JAVA17_HOME)/bin:$$PATH" $(VENV_PY) pipelines/streaming/speed_layer.py \
		--run-id live_demo_$(DAY) --replay-day $(DAY) --start-hour $(START_HOUR) --end-hour $(END_HOUR) \
		--topic $(REPLAY_TOPIC) --starting-offsets earliest --idle-stop-sec 20 --max-wall-sec 600 \
		--progress-out /tmp/hcmc_live_spark_$(DAY).json &
	@sleep 15
	@caffeinate -i $(VENV_PY) pipelines/streaming/replay_producer.py \
		--day $(DAY) --start-hour $(START_HOUR) --end-hour $(END_HOUR) \
		--topic $(REPLAY_TOPIC) --speed $(SPEED) --stats-out /tmp/hcmc_live_prod_$(DAY).json
	@wait

test:
	JAVA_HOME=$(JAVA17_HOME) PATH="$(JAVA17_HOME)/bin:$$PATH" PYTHONPATH=backend $(VENV_PY) -m pytest -v backend/tests/test_api.py tests/

audit:
	$(VENV_PY) scripts/audit_results.py

dist:
	$(VENV_PY) scripts/build_dist.py

local-backend:
	PYTHONPATH=backend $(VENV_PY) -m uvicorn app.main:app --reload --host 0.0.0.0 --port 8000

local-frontend:
	npm --prefix frontend run dev -- --port 3000
