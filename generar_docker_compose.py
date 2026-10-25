import argparse
from pathlib import Path

import yaml


BATCH_SIZE = 1000

def create_rabbitmq():
    return {
        "build": {
            "context": "./src/Rabbitmq",
            "dockerfile": "Dockerfile",
        },
        "container_name": "rabbitmq",
        "environment": [
            "RABBITMQ_LOG_LEVELS=error",
        ],
        "healthcheck": {
            "interval": "5s",
            "retries": 10,
            "start_period": "50s",
            "test": "rabbitmq-diagnostics check_port_connectivity",
            "timeout": "3s",
        },
        "ports": [
            "5672:5672",
            "15672:15672",
        ],
    }


def create_gateway():
    return {
        "build": {
            "context": "./src/",
            "dockerfile": "gateway/Dockerfile",
        },
        "container_name": "gateway",
        "depends_on": {
            "rabbitmq": {
                "condition": "service_healthy",
            }
        },
        "environment": [
            "INPUT_QUEUE=results_queue",
            "MOM_HOST=rabbitmq",
            "OUTPUT_QUEUE_QUERY_1_2=input_queue_1_2",
            "OUTPUT_QUEUE_QUERY_3_4_5=input_queue_3_4_5",
            "PYTHONUNBUFFERED=1",
            "SERVER_HOST=gateway",
            "SERVER_PORT=9090",
        ],
    }


def create_client(client_id):
    return {
        "build": {
            "context": "./src/",
            "dockerfile": "client/Dockerfile",
        },
        "container_name": f"client_{client_id}",
        "depends_on": [
            "gateway",
        ],
        "environment": [
            "INPUT_FILE=/input/wiki_sample.csv",
            f"OUTPUT_FILE=/output/output_{client_id}.csv",
            "PYTHONUNBUFFERED=1",
            "SERVER_HOST=gateway",
            "SERVER_PORT=9090",
            f"BATCH_SIZE={BATCH_SIZE}",
        ],
        "volumes": [
            "./input:/input",
            "./output:/output",
        ],
    }

def create_worker_general_filter(worker_id, amount):
    return {
        "build": {
            "context": "./src/",
            "dockerfile": "workers/general_filter/Dockerfile",
        },
        "container_name": f"general_filter_{worker_id}",
        "depends_on": [
            "gateway",
        ],
        "environment": [
            f"ID={worker_id}",
            "MOM_HOST=rabbitmq",
            "INPUT_QUEUE_QUERY_1_2=input_queue_1_2",
            "OUTPUT_QUEUE_RESULTS=results_queue",
            "OUTPUT_QUEUE_DOWNLOADER=input_queue_downloader",
            f"GENERAL_FILTER_AMMOUNT={amount}",
            "GENERAL_FILTER_PREFIX=general_filter",
            "PYTHONUNBUFFERED=1",
        ],
    }

def generate_compose(
    clients,
    general_filter_workers,  
):
    services = {}

    # Servicios únicos
    services["rabbitmq"] = create_rabbitmq()
    services["gateway"] = create_gateway()

    # Clientes
    for client_id in range(clients):
        services[f"client_{client_id}"] = create_client(client_id)

    # General Filter Workers
    for worker_id in range(general_filter_workers):
        services[f"general_filter_{worker_id}"] = create_worker_general_filter(worker_id, general_filter_workers)

    return {
        "services": services,
    }


def parse_arguments():
    parser = argparse.ArgumentParser(
        description="Genera un docker-compose.yaml parametrizable."
    )

    parser.add_argument(
        "--clients",
        type=int,
        default=1,
        help="Cantidad de clientes.",
    )

    parser.add_argument(
        "--general-filters",
        type=int,
        default=1,
        help="Cantidad de workers de general_filter.",
    )

    return parser.parse_args()


def validate_arguments(args):
    if args.clients <= 0:
        raise ValueError("--clients debe ser mayor a 0.")

def main():
    args = parse_arguments()

    try:
        validate_arguments(args)
    except ValueError as error:
        print(f"Error: {error}")
        return

    compose = generate_compose(
        clients=args.clients,
        general_filter_workers=args.general_filters,
    )

    output_file = Path("docker-compose.yaml")

    with output_file.open("w", encoding="utf-8") as file:
        yaml.safe_dump(
            compose,
            file,
            sort_keys=False,
            default_flow_style=False,
        )

    print(f"Generado: {output_file}")
    print(f"Clientes: {args.clients}")

if __name__ == "__main__":
    main()