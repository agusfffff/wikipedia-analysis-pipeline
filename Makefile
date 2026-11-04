SCENARIO ?= 1

.PHONY: all up down logs build switch gen clean ps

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

clean:
	docker compose down -v --remove-orphans
	rm -rf output/*
	git checkout -- output/.gitkeep
