SCENARIO ?= 1

.PHONY: all up up-infra up-clients down logs build switch gen clean ps chaos-kill watch-failures

all: build

up:
	docker compose up -d --build

up-infra:
	@docker compose config --services | grep -v '^client_' | xargs docker compose up -d

up-clients:
	docker compose up -d client_1 client_2 client_3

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

clean:
	docker compose down -v --remove-orphans
	rm -rf output/*
	git checkout -- output/.gitkeep
