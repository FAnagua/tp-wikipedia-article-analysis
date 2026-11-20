SHELL := /bin/bash
PWD := $(shell pwd)

up:
	mkdir -p output
	find output -mindepth 1 -maxdepth 1 -exec rm -rf -- {} +
	COMPOSE_HTTP_TIMEOUT=300 docker compose -f docker-compose.yaml up --build --remove-orphans --detach
	docker compose -f docker-compose.yaml logs --follow
.PHONY: up

down:
	docker compose -f docker-compose.yaml stop -t 5
	docker compose -f docker-compose.yaml down
.PHONY: down

logs:
	docker compose -f docker-compose.yaml logs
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
