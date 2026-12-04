import argparse
from pathlib import Path

import yaml


BATCH_SIZE = 1000
DEFAULT_WATCHDOGS = 3
WATCHDOG_PREFIX = "bully_node"
LOG_LEVEL_ENV = "LOG_LEVEL=${LOG_LEVEL:-INFO}"
PING_PORT_ENV = "PING_PORT=9200"


def create_watchdogs(amount, workers):
    names = [f"{WATCHDOG_PREFIX}_{node_id}" for node_id in range(amount)]
    services = {}
    for node_id, name in enumerate(names):
        peers = ",".join([peer for peer in names if peer != name] + workers)
        services[name] = {
            "build": {"context": "./src/", "dockerfile": "watchdog/Dockerfile"},
            "container_name": name,
            "environment": [
                f"ID={node_id}",
                f"BULLY_AMOUNT={amount}",
                f"BULLY_PREFIX={WATCHDOG_PREFIX}",
                "BULLY_BASE_PORT=9100",
                "HEARTBEAT_INTERVAL=2.0",
                "RPC_TIMEOUT=1.0",
                "PING_PORT=9200",
                "PONG_PORT=9201",
                "MAX_RETRIES=3",
                f"MONITORED_SERVICES={peers}",
                "PYTHONUNBUFFERED=1",
            ],
            "volumes": ["/var/run/docker.sock:/var/run/docker.sock"],
        }
    return services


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

def create_gateway(word_reducer_amount, average_filter_amount):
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
            f"WORD_REDUCER_AMOUNT={word_reducer_amount}",
            f"AVERAGE_FILTER_AMOUNT={average_filter_amount}",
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
            "INPUT_DIR=/input",
            "MAX_INPUT_FILES=${MAX_INPUT_FILES:-}",
            f"OUTPUT_FILE_Q1=/output/output_q1_{client_id}.csv",
            f"OUTPUT_FILE_Q2=/output/output_q2_{client_id}.csv",
            f"OUTPUT_FILE_Q3=/output/output_q3_{client_id}.csv",
            f"OUTPUT_FILE_Q4=/output/output_q4_{client_id}.csv",
            f"OUTPUT_FILE_Q5=/output/output_q5_{client_id}.csv",
            f"PATH_TO_IMAGES=/output/images/client_{client_id}",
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

def create_worker_general_filter(worker_id, amount, downloader_amount):
    return {
        "build": {
            "context": "./src/",
            "dockerfile": "workers/general_filter/Dockerfile",
        },
        "container_name": f"general_filter_{worker_id}",
        "volumes": [f"general_filter_state_{worker_id}:/query-state"],
        "depends_on": [
            "gateway",
        ],
        "environment": [
            f"ID={worker_id}",
            "MOM_HOST=rabbitmq",
            "INPUT_QUEUE_QUERY_1_2=input_queue_1_2",
            "OUTPUT_QUEUE_RESULTS=results_queue",
            "OUTPUT_QUEUE_DOWNLOADER=input_queue_downloader",
            f"GENERAL_FILTER_AMOUNT={amount}",
            f"DOWNLOADER_AMOUNT={downloader_amount}",
            "GENERAL_FILTER_PREFIX=general_filter",
            PING_PORT_ENV,
            "PYTHONUNBUFFERED=1",
        ],
    }

def create_worker_stopword_filter(worker_id, sum_amount, word_map_amount, total_word_sum_amount):
    return {
        "build": {
            "context": "./src/",
            "dockerfile": "workers/stopwords_filter/Dockerfile",
        },
        "container_name": f"stopwords_filter_{worker_id}",
        "volumes": [f"stopwords_filter_state_{worker_id}:/query-state"],
        "depends_on": [
            "gateway",
        ],
        "environment": [
            f"ID={worker_id}",
            "MOM_HOST=rabbitmq",
            "INPUT_QUEUE=input_queue_3_4_5",
            "OUTPUT_QUEUE_QUERY_3=queue_query_3",
            "OUTPUT_QUEUE_QUERY_4=queue_query_4",
            "OUTPUT_QUEUE_QUERY_5=queue_query_5",
            f"SUM_AMOUNT={sum_amount}",
            f"TOTAL_WORD_SUM_AMOUNT={total_word_sum_amount}",
            f"WORD_MAP_AMOUNT={word_map_amount}",
            PING_PORT_ENV,
            "PYTHONUNBUFFERED=1",
        ],
    }

def create_worker_downloader(worker_id, amount, general_filter_amount):
    return {
        "build": {
            "context": "./src/",
            "dockerfile": "workers/downloader/Dockerfile",
        },
        "container_name": f"downloader_{worker_id}",
        "volumes": [f"downloader_state_{worker_id}:/query-state"],
        "depends_on": [
            "gateway",
        ],
        "environment": [
            f"ID={worker_id}",
            "MOM_HOST=rabbitmq",
            "INPUT_QUEUE_DOWNLOADER=input_queue_downloader",
            "OUTPUT_QUEUE_RESULTS=results_queue",
            f"DOWNLOADER_AMOUNT={amount}",
            f"GENERAL_FILTER_AMOUNT={general_filter_amount}",
            "DOWNLOADER_PREFIX=downloader",
            PING_PORT_ENV,
            "PYTHONUNBUFFERED=1",
        ],
    }

def create_worker_word_map(worker_id, word_map_amount, reducer_amount, stopword_filter_amount):
    return {
        "build": {
            "context": "./src/",
            "dockerfile": "workers/word_map/Dockerfile",
        },
        "container_name": f"word_map_{worker_id}",
        "volumes": [f"word_map_state_{worker_id}:/query-state"],
        "depends_on": [
            "gateway",
        ],
        "environment": [
            f"ID={worker_id}",
            "MOM_HOST=rabbitmq",
            "INPUT_QUEUE=queue_query_3",
            f"MAP_AMOUNT={word_map_amount}",
            "MAP_PREFIX=word_map",
            f"STOPWORDS_FILTER_AMOUNT={stopword_filter_amount}",
            f"BATCH_SIZE={BATCH_SIZE}",
            "REDUCER_PREFIX=word_reducer",
            f"REDUCER_AMOUNT={reducer_amount}",
            PING_PORT_ENV,
            "PYTHONUNBUFFERED=1",
        ],
    }

def create_worker_word_reducer(worker_id, reducer_amount, map_amount):
    return {
        "build": {
            "context": "./src/",
            "dockerfile": "workers/word_reducer/Dockerfile",
        },
        "container_name": f"word_reducer_{worker_id}",
        "volumes": [f"word_reducer_state_{worker_id}:/query-state"],
        "depends_on": [
            "gateway",
        ],
        "environment": [
            f"ID={worker_id}",
            "MOM_HOST=rabbitmq",
            "OUTPUT_QUEUE=results_queue",
            "REDUCER_PREFIX=word_reducer",
            f"REDUCER_AMOUNT={reducer_amount}",
            f"MAP_AMOUNT={map_amount}",
            PING_PORT_ENV,
            "PYTHONUNBUFFERED=1",
        ],
    }

def create_sum(sum_id, sum_amount, agg_amount, stopwords_filter_amount):
    return {
        "build": {
            "context": "./src/",
            "dockerfile": "workers/repeated_word_sum/Dockerfile",
        },
        "container_name": f"sum_{sum_id}",
        "volumes": [f"sum_state_{sum_id}:/query-state"],
        "depends_on": [
            "gateway",
        ],
        "environment": [
            f"AGGREGATION_AMOUNT={agg_amount}",
            "AGGREGATION_PREFIX=aggregation",
            f"ID={sum_id}",
            "MOM_HOST=rabbitmq",
            f"INPUT_QUEUE=queue_query_4_{sum_id}",
            f"SUM_AMOUNT={sum_amount}",
            f"STOPWORDS_FILTER_AMOUNT={stopwords_filter_amount}",
            "SUM_PREFIX=sum",
            PING_PORT_ENV,
            "PYTHONUNBUFFERED=1",
        ],
    }

def create_agg(agg_id, sum_amount, agg_amount):
    return {
        "build": {
            "context": "./src/",
            "dockerfile": "workers/word_aggregator/Dockerfile",
        },
        "container_name": f"aggregation_{agg_id}",
        "volumes": [f"aggregation_state_{agg_id}:/query-state"],
        "depends_on": [
            "gateway",
        ],
        "environment": [
            f"AGGREGATION_AMOUNT={agg_amount}",
            "AGGREGATION_PREFIX=aggregation",
            f"ID={agg_id}",
            "MOM_HOST=rabbitmq",
            "OUTPUT_QUEUE=results_queue",
            f"SUM_AMOUNT={sum_amount}",
            "TOP_SIZE=20",
            PING_PORT_ENV,
            "PYTHONUNBUFFERED=1",
        ],
    }

def create_total_word_sum(total_word_sum_id, average_join_amount, total_word_sum_amount, stopword_filter_amount, average_filter_amount):
    return {
        "build": {
            "context": "./src/",
            "dockerfile": "workers/total_word_sum/Dockerfile",
        },
        "container_name": f"total_word_sum_{total_word_sum_id}",
        "volumes": [f"total_word_sum_state_{total_word_sum_id}:/query-state"],
        "depends_on": [
            "gateway",
        ],
        "environment": [
            f"AVERAGE_JOIN_AMOUNT={average_join_amount}",
            f"AVERAGE_FILTER_AMOUNT={average_filter_amount}",
            f"STOPWORDS_FILTER_AMOUNT={stopword_filter_amount}",
            "AVERAGE_JOIN_PREFIX=average_join",
            f"ID={total_word_sum_id}",
            "MOM_HOST=rabbitmq",
            "INPUT_QUEUE=queue_query_5",
            "OUTPUT_QUEUE_2021=input_queue_average_filter",
            f"TOTAL_WORD_SUM_AMOUNT={total_word_sum_amount}",
            "TOTAL_WORD_SUM_PREFIX=total_word_sum",
            PING_PORT_ENV,
            "PYTHONUNBUFFERED=1",
        ],
    }

def create_average_join(average_join_id, average_join_amount, total_word_sum_amount, average_filter_amount):
    return {
        "build": {
            "context": "./src/",
            "dockerfile": "workers/average_join/Dockerfile",
        },
        "container_name": f"average_join_{average_join_id}",
        "volumes": [f"average_join_state_{average_join_id}:/query-state"],
        "depends_on": [
            "gateway",
        ],
        "environment": [
            f"AVERAGE_JOIN_AMOUNT={average_join_amount}",
            f"AVERAGE_FILTER_AMOUNT={average_filter_amount}",
            "AVERAGE_JOIN_PREFIX=average_join",
            f"ID={average_join_id}",
            "MOM_HOST=rabbitmq",
            "OUTPUT_QUEUE=input_queue_average_filter",
            f"TOTAL_WORD_SUM_AMOUNT={total_word_sum_amount}",
            "TOTAL_WORD_SUM_PREFIX=total_word_sum",
            PING_PORT_ENV,
            "PYTHONUNBUFFERED=1",
        ],
    }

def create_average_filter(average_filter_id, average_filter_amount, total_word_sum_amount):
    return {
        "build": {
            "context": "./src/",
            "dockerfile": "workers/average_filter/Dockerfile",
        },
        "container_name": f"average_filter_{average_filter_id}",
        "volumes": [f"average_filter_state_{average_filter_id}:/query-state"],
        "depends_on": [
            "gateway",
        ],
        "environment": [
            f"AVERAGE_FILTER_AMOUNT={average_filter_amount}",
            f"TOTAL_WORD_SUM_AMOUNT={total_word_sum_amount}",
            "AVERAGE_FILTER_PREFIX=average_filter",
            f"ID={average_filter_id}",
            "MOM_HOST=rabbitmq",
            "INPUT_QUEUE=input_queue_average_filter",
            "OUTPUT_QUEUE=results_queue",
            PING_PORT_ENV,
            "PYTHONUNBUFFERED=1",
            f"BATCH_SIZE={BATCH_SIZE}",
        ],
    }

def generate_compose(
    clients,
    general_filter_workers,
    stopword_filter_workers,
    downloader_workers,
    sum_amount,
    agg_amount,
    word_map_amount,
    word_reducer_amount,
    total_word_sum_amount,
    average_join_amount,
    average_filter_amount,
    watchdogs=DEFAULT_WATCHDOGS,
):
    services = {}

    # Servicios únicos
    services["rabbitmq"] = create_rabbitmq()
    services["gateway"] = create_gateway(word_reducer_amount, average_filter_amount)
    services["gateway"]["environment"].extend([
        f"GENERAL_FILTER_AMOUNT={general_filter_workers}",
        f"DOWNLOADER_AMOUNT={downloader_workers}",
        f"STOPWORDS_FILTER_AMOUNT={stopword_filter_workers}",
    ])

    # Clientes
    for client_id in range(clients):
        services[f"client_{client_id}"] = create_client(client_id)

    # General Filter Workers
    for worker_id in range(general_filter_workers):
        services[f"general_filter_{worker_id}"] = create_worker_general_filter(worker_id, general_filter_workers, downloader_workers)

    # Stopword Filter Workers
    for worker_id in range(stopword_filter_workers):
        services[f"stopwords_filter_{worker_id}"] = create_worker_stopword_filter(worker_id, sum_amount, word_map_amount, total_word_sum_amount)

    # Downloader Workers
    for worker_id in range(downloader_workers):
        services[f"downloader_{worker_id}"] = create_worker_downloader(worker_id, downloader_workers, general_filter_workers)

    for sum_id in range(sum_amount):
        services[f"sum_{sum_id}"] = create_sum(sum_id, sum_amount, agg_amount, stopword_filter_workers)

    for agg_id in range(agg_amount):
        services[f"aggregation_{agg_id}"] = create_agg(agg_id, sum_amount, agg_amount)
    
    # Word Map Workers
    for worker_id in range(word_map_amount):
        services[f"word_map_{worker_id}"] = create_worker_word_map(worker_id, word_map_amount, word_reducer_amount, stopword_filter_workers)

    # Word Reducer Workers
    for worker_id in range(word_reducer_amount):
        services[f"word_reducer_{worker_id}"] = create_worker_word_reducer(worker_id, word_reducer_amount, word_map_amount)

    # Total word sum
    for total_word_sum_id in range(total_word_sum_amount):
        services[f"total_word_sum_{total_word_sum_id}"] = create_total_word_sum(total_word_sum_id, average_join_amount, total_word_sum_amount, stopword_filter_workers, average_filter_amount)

    # Average join
    for average_join_id in range(average_join_amount):
        services[f"average_join_{average_join_id}"] = create_average_join(average_join_id, average_join_amount, total_word_sum_amount, average_filter_amount)

    # Average filter
    for average_filter_id in range(average_filter_amount):
        services[f"average_filter_{average_filter_id}"] = create_average_filter(average_filter_id, average_filter_amount, total_word_sum_amount)

    monitored_workers = list(services)
    services.update(create_watchdogs(watchdogs, monitored_workers))
    for service in services.values():
        if "environment" in service:
            service["environment"].append(LOG_LEVEL_ENV)
    return {
        "services": services,
        "volumes": {
            **{f"general_filter_state_{i}": {} for i in range(general_filter_workers)},
            **{f"downloader_state_{i}": {} for i in range(downloader_workers)},
            **{f"stopwords_filter_state_{i}": {} for i in range(stopword_filter_workers)},
            **{f"word_map_state_{i}": {} for i in range(word_map_amount)},
            **{f"word_reducer_state_{i}": {} for i in range(word_reducer_amount)},
            **{f"sum_state_{i}": {} for i in range(sum_amount)},
            **{f"aggregation_state_{i}": {} for i in range(agg_amount)},
            **{f"total_word_sum_state_{i}": {} for i in range(total_word_sum_amount)},
            **{f"average_join_state_{i}": {} for i in range(average_join_amount)},
            **{f"average_filter_state_{i}": {} for i in range(average_filter_amount)},
        },
    }


def parse_arguments():
    parser = argparse.ArgumentParser(
        description="Genera un docker-compose.yaml parametrizable."
    )
    parser.add_argument(
        "--watchdogs",
        type=int,
        default=DEFAULT_WATCHDOGS,
        help="Cantidad de watchdogs (mínimo 1, por defecto %(default)s).",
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

    parser.add_argument(
        "--stopwords-filters",
        type=int,
        default=1,
        help="Cantidad de workers de stopword_filter.",
    )

    parser.add_argument(
        "--downloaders",
        type=int,
        default=1,
        help="Cantidad de workers de downloader.",
    )

    parser.add_argument(
        "--word-maps",
        type=int,
        default=1,
        help="Cantidad de workers de word_map.",
    )

    parser.add_argument(
        "--word-reducers",
        type=int,
        default=1,
        help="Cantidad de workers de word_reducer.",
    )

    parser.add_argument(
        "--sums",
        type=int,
        default=1,
        help="Cantidad de sums para query 4.",
    )

    parser.add_argument(
        "--aggs",
        type=int,
        default=1,
        help="Cantidad de Aggregators para query 4.",
    )

    parser.add_argument(
        "--total-word-sums",
        type=int,
        default=1,
        help="Cantidad de Total Word Sums para query 5",
    )

    parser.add_argument(
        "--average-joins",
        type=int,
        default=1,
        help="Cantidad de Average Joins para query 5",
    )

    parser.add_argument(
        "--average-filters",
        type=int,
        default=1,
        help="Cantidad de Average Filters para query 5",
    )
    return parser.parse_args()


def validate_arguments(args):
    if args.watchdogs <= 0:
        raise ValueError("--watchdogs debe ser mayor a 0.")
    if args.clients <= 0:
        raise ValueError("--clients debe ser mayor a 0.")
    if args.general_filters <= 0:
        raise ValueError("--general-filters debe ser mayor a 0.")
    if args.stopwords_filters <= 0:
        raise ValueError("--stopword-filters debe ser mayor a 0.")
    if args.downloaders <= 0:
        raise ValueError("--downloaders debe ser mayor a 0.")
    if args.sums <= 0:
        raise ValueError("--sums debe ser mayor a 0.")
    if args.aggs <= 0:
        raise ValueError("--aggs debe ser mayor a 0.")
    if args.word_maps <= 0:
        raise ValueError("--word-maps debe ser mayor a 0.")
    if args.word_reducers <= 0:
        raise ValueError("--word-reducers debe ser mayor a 0.")
    if args.total_word_sums <= 0:
        raise ValueError("--total-word-sums debe ser mayor a 0.")
    if args.average_joins <= 0:
        raise ValueError("--average-joins debe ser mayor a 0.")
    if args.average_filters <= 0:
        raise ValueError("--average-filters debe ser mayor a 0.")

def main():
    args = parse_arguments()

    validate_arguments(args)
    compose = generate_compose(
        clients=args.clients,
        general_filter_workers=args.general_filters,
        stopword_filter_workers=args.stopwords_filters,
        downloader_workers=args.downloaders,
        sum_amount=args.sums,
        agg_amount=args.aggs,
        word_map_amount=args.word_maps,
        word_reducer_amount=args.word_reducers,
        total_word_sum_amount=args.total_word_sums,
        average_join_amount=args.average_joins,
        average_filter_amount=args.average_filters,
        watchdogs=args.watchdogs,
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
    try:
        main()
    except ValueError as error:
        raise SystemExit(f"Error: {error}")
