import logging
import os
import random
import subprocess
import time
from fnmatch import fnmatchcase
from pathlib import Path

import yaml


def load_config():
    with Path(__file__).with_name("chaos.yaml").open(encoding="utf-8") as file:
        config = yaml.safe_load(file)

    if not isinstance(config, dict):
        raise ValueError("chaos.yaml debe contener un mapa de configuración")

    targets = config.get("targets")
    if not isinstance(targets, list) or not targets or not all(
        isinstance(pattern, str) and pattern.strip() for pattern in targets
    ):
        raise ValueError("targets debe ser una lista de patrones no vacíos")

    for key in ("interval_seconds", "max_kills_per_round"):
        value = config.get(key)
        if type(value) is not int or value < 1:
            raise ValueError(f"{key} debe ser un entero positivo")

    seed = config.get("seed")
    if seed is not None and type(seed) is not int:
        raise ValueError("seed debe ser un entero o null")

    return config


def docker(*args):
    return subprocess.run(
        ["docker", *args], capture_output=True, text=True, check=True, timeout=10
    ).stdout


def running_targets(project, patterns):
    containers = docker(
        "ps",
        "--no-trunc",
        "--filter", f"label=com.docker.compose.project={project}",
        "--filter", "status=running",
        "--format", '{{.ID}}\t{{.Label "com.docker.compose.service"}}'
        '\t{{.Label "com.docker.compose.oneoff"}}',
    )
    candidates = []
    for line in containers.splitlines():
        container_id, service, one_off = line.split("\t")
        if not service or service == "chaos-monkey" or one_off.lower() == "true":
            continue
        if any(fnmatchcase(service, pattern) for pattern in patterns):
            candidates.append((service, container_id))
    return sorted(candidates)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    project = os.environ.get("COMPOSE_PROJECT_NAME")
    if not project:
        logging.error("Falta el nombre del proyecto Compose")
        return 1

    try:
        config = load_config()
    except (OSError, ValueError, yaml.YAMLError) as error:
        logging.error("No se pudo cargar la configuración: %s", error)
        return 1

    patterns = config["targets"]
    interval = config["interval_seconds"]
    limit = config["max_kills_per_round"]
    rng = random.Random(config.get("seed"))
    logging.info(
        "Proyecto=%s targets=%s intervalo=%ss máximo_por_ronda=%s",
        project, patterns, interval, limit,
    )

    while True:
        time.sleep(interval)
        try:
            candidates = running_targets(project, patterns)
        except (subprocess.SubprocessError, OSError) as error:
            logging.warning(
                "No se pudo listar contenedores: %s", getattr(error, "stderr", None) or error
            )
            continue

        if not candidates:
            logging.debug("Sin contenedores elegibles en esta ronda")

        for service, container_id in rng.sample(candidates, min(limit, len(candidates))):
            try:
                docker("kill", "--signal", "SIGKILL", container_id)
            except (subprocess.SubprocessError, OSError) as error:
                logging.warning(
                    "Falló SIGKILL a %s (%s): %s",
                    service, container_id[:12], getattr(error, "stderr", None) or error,
                )
                continue
            logging.info("SIGKILL enviado a %s (%s)", service, container_id[:12])


if __name__ == "__main__":
    raise SystemExit(main())
