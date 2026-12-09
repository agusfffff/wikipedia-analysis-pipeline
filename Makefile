SCENARIO ?= 1

.PHONY: all up up-infra up-clients up-clientes down logs build switch gen clean ps chaos-kill watch-failures watch-ps watch-abort

all: build

up:
	docker compose up -d --build

up-infra:
	@docker compose config --services | grep -v '^client_' | xargs docker compose up -d

up-clients:
	@services=$$(docker compose config --services | grep -E '^client_[0-9]+$$' || true); \
	if [ -z "$$services" ]; then \
		echo "No client services found in docker-compose.yaml" >&2; \
		exit 1; \
	fi; \
	docker compose up -d $$services

up-clientes: up-clients

down:
	docker compose down -v --remove-orphans

logs:
	docker compose logs -f

build:
	docker compose build

gen:
	python3 scripts/gen_scenario.py

switch:
	@if [ -f "scenarios/$(SCENARIO).yaml" ]; then \
		cp "scenarios/$(SCENARIO).yaml" docker-compose.yaml; \
		echo "Switched active configuration to scenario $(SCENARIO)"; \
	else \
		echo "Error: scenarios/$(SCENARIO).yaml does not exist"; \
		exit 1; \
	fi

ps:
	docker compose ps

chaos-kill:
	@if [ -z "$(TARGET)" ]; then \
		echo "Usage: make chaos-kill TARGET=<service_or_container>"; \
		exit 1; \
	fi
	docker compose exec chaos_monkey /app/chaos_monkey kill $(TARGET)

watch-failures:
	@./scripts/watch_failures.sh $(SINCE)

watch-ps:
	@./scripts/watch_ps.sh

watch-abort:
	@./scripts/watch_abort.sh

SCENARIO_ARGS ?=
FAULT_SCENARIOS := chaos-random catastrophe leader client-drop duplication all

.PHONY: $(addprefix scenario-,$(FAULT_SCENARIOS))
$(addprefix scenario-,$(FAULT_SCENARIOS)): scenario-%:
	@./scripts/fault_scenarios.sh $* $(SCENARIO_ARGS)

clean:
	docker compose down -v --remove-orphans
	rm -rf output/*
	git checkout -- output/.gitkeep
