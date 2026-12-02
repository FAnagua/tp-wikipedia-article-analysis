SHELL := /bin/bash
PWD := $(shell pwd)
COMPOSE := docker compose -f docker-compose.yaml
COMPOSE_WITH_CHAOS := $(COMPOSE) -f docker-compose.chaos.yaml --profile chaos

export LOG_LEVEL ?= INFO

up: COMPOSE_UP := $(COMPOSE)
up-chaos: COMPOSE_UP := $(COMPOSE_WITH_CHAOS)

up up-chaos:
	mkdir -p output
	find output -mindepth 1 -maxdepth 1 -exec rm -rf -- {} +
	$(COMPOSE_UP) build --quiet
	COMPOSE_HTTP_TIMEOUT=300 $(COMPOSE_UP) up --remove-orphans
.PHONY: up up-chaos

down:
	$(COMPOSE_WITH_CHAOS) stop -t 5
	$(COMPOSE_WITH_CHAOS) down
.PHONY: down

logs:
	$(COMPOSE_WITH_CHAOS) logs
.PHONY: logs

test:
	python3 tests/run.py
.PHONY: test

serial:
	mkdir -p tests/expected
	find tests/expected -mindepth 1 -maxdepth 1 -exec rm -rf -- {} +
	python3 serial_execution.py --input-dir ./input
.PHONY: serial

switch:
	@echo Escenarios de prueba:
	@echo "1) Un cliente, una sola réplica de cada elemento"
	@echo "2) Dos clientes, una sola réplica de cada elemento"
	@echo "3) Un cliente, 3 réplicas de cada elemento"
	@echo "4) Dos clientes, 3 réplicas de cada elemento"
	
	@read -p "Selecciona uno [1-4]: " option;	\
	cp ./scenarios/$${option}.yaml docker-compose.yaml
.PHONY: switch
