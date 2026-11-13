SCENARIO ?= 1

.PHONY: all up down logs build switch gen clean ps chaos-kill

all: build

up:
	docker compose up -d --build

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

clean:
	docker compose down -v --remove-orphans
	rm -rf output/*
	git checkout -- output/.gitkeep
