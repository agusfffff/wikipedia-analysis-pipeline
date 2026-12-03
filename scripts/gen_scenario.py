#!/usr/bin/env python3
"""Genera un docker-compose.yaml a partir de un .env con la cantidad de
instancias de cada nodo del pipeline.

Uso:
    python3 scripts/gen_scenario.py [env-file] [output]

Por defecto lee .env del root del repo y escribe docker-compose.yaml, listo
para `docker compose up`.

Cada variable define cuantas instancias de ese nodo se crean; todas las
etapas stateful reciben ademas la cantidad de sus productores upstream para
la coordinacion de EOF (stagesync):
  - results_q1 espera PARSER_QUANTITY closure reports
  - results_q2 espera PARSER_QUANTITY closure reports (el parser los manda directo)
  - los top20_reducer esperan PARSER_QUANTITY ParsedEOF (el parser los manda directo)
  - top20_joiner espera PARTITIONS_R parciales y reparte por TOP20_JOINER_QUANTITY
  - sum_q5 espera PARSER_QUANTITY ParsedEOF (el parser los manda directo) y reparte entre AVG_JOINER_QUANTITY joiners
  - avg_joiner espera SUM_Q5_QUANTITY parciales
  - filter_q5 espera PARSER_QUANTITY ParsedEOF (el parser los manda directo) y el promedio, y manda los resultados al gateway
"""

import os
import re
import sys

import yaml

DEFAULTS = {
    "ROUTER_QUANTITY": 1,
    "GATEWAY_QUANTITY": 3,
    "PARSER_QUANTITY": 3,
    "RESULTS_Q1_QUANTITY": 3,
    "RESULTS_Q2_QUANTITY": 3,
    "TOKENIZER_QUANTITY": 3,
    "IMAGES_DOWNLOADER_QUANTITY": 3,
    "SPLIT_WORDS_QUANTITY": 3,
    "PARTITIONS_R": 2,
    "SUM_Q4_QUANTITY": 3,
    "TOP20_JOINER_QUANTITY": 3,
    "COUNT_WORDS_QUANTITY": 3,
    "SUM_Q5_QUANTITY": 3,
    "AVG_JOINER_QUANTITY": 3,
    "FILTER_Q5_QUANTITY": 3,
    "CLIENT_QUANTITY": 3,
    "CLIENT_DATA_DIR": "/data/demo1",
    "MOCK_IMAGE_DOWNLOAD": "false",
    "CHAOS_MONKEY_QUANTITY": 1,
    "CHAOS_INTERVAL": "1s",
    "CHAOS_INITIAL_DELAY": "1s",
    "CHAOS_COOLDOWN": "4s",
    "CHAOS_SIGNAL": "SIGKILL",
    "CHAOS_TARGETS": "",
    "CHAOS_EXCLUDE": "rabbitmq,client,chaos_monkey,watchdog,router,gateway",
    "WD_RECONNECT_INTERVAL": "1s",
    "WD_TCP_KEEPALIVE": "5s",
    "WD_ELECTION_TIMEOUT": "5s",
    "WD_REJOIN_OBSERVER_PERIOD": "10s",
    "WD_PING_INTERVAL": "500ms",
    "WD_PING_TIMEOUT": "250ms",
    "WD_MISSED_PINGS": 2,
    "WD_NO_PROGRESS_WINDOW": "30s",
    "WD_IMAGES_DOWNLOADER_WINDOW": "90s",
    "WD_START_GRACE": "20s",
    "WD_RESTART_COOLDOWN": "10s",
    "WD_MAX_RESTART_ATTEMPTS": 5,
    "WD_FAIL_BACKOFF": "10m",
    "DUP_INJECT_RATE": "",
}

OPTIONAL_QUANTITIES = {"CHAOS_MONKEY_QUANTITY"}

NETWORK = "distri_net"
GO_IMAGE = "tp-wikimedia"
RABBIT_ENV = ["RABBIT_HOST=rabbitmq", "RABBIT_PORT=5672", "STATE_DIR=/var/lib/tp-state"]


class ComposeDumper(yaml.Dumper):
    """Dumps sequences indented under their key, matching the hand-written
    compose style (PyYAML defaults to indentless sequences)."""

    def increase_indent(self, flow=False, indentless=False):
        return super().increase_indent(flow, False)


def _str_representer(dumper, data):
    # quote strings that YAML could misparse (e.g. "5672:5672" ports) or that
    # the hand-written compose quoted
    if ":" in data:
        return dumper.represent_scalar("tag:yaml.org,2002:str", data, style='"')
    return dumper.represent_scalar("tag:yaml.org,2002:str", data)


ComposeDumper.add_representer(str, _str_representer)


class FlowSeq(list):
    """A list that dumps in flow style with quoted items, e.g.
    test: ["CMD", "rabbitmq-diagnostics", "-q", "check_port_connectivity"]"""


def _flowseq_representer(dumper, data):
    node = yaml.SequenceNode("tag:yaml.org,2002:seq", [], flow_style=True)
    for item in data:
        if isinstance(item, str):
            node.value.append(dumper.represent_scalar("tag:yaml.org,2002:str", item, style='"'))
        else:
            node.value.append(dumper.represent_data(item))
    return node


ComposeDumper.add_representer(FlowSeq, _flowseq_representer)


def load_config(path):
    cfg = dict(DEFAULTS)
    if os.path.exists(path):
        with open(path) as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                key, _, value = line.partition("=")
                cfg[key.strip()] = value.strip().strip('"').strip("'")
    for key, default in DEFAULTS.items():
        if isinstance(default, int):
            try:
                cfg[key] = int(cfg[key])
            except ValueError:
                sys.exit(f"{key} debe ser un entero, got {cfg[key]!r}")
            min_val = 0 if key in OPTIONAL_QUANTITIES else 1
            if cfg[key] < min_val:
                sys.exit(f"{key} debe ser >= {min_val}, got {cfg[key]}")
    return cfg


def ready_healthcheck():
    """Healthy once the node created /tmp/ready (common/ready), i.e. it is
    about to consume. Clients wait for every node to be healthy."""
    return {
        "test": FlowSeq(["CMD", "test", "-f", "/tmp/ready"]),
        "interval": "1s",
        "timeout": "1s",
        "retries": 60,
    }


def go_service(name):
    """Every Go service runs the same image (src/Dockerfile holds all the
    binaries); entrypoint picks the binary. Only the router builds it: compose
    exports one image per service with a build key, even if they share it, and
    dozens of parallel exports crash BuildKit."""
    return {
        "image": GO_IMAGE,
        "pull_policy": "never",
        "entrypoint": FlowSeq([f"/app/{name}"]),
    }


def node(name, env, ports=None, depends_on_rabbit=True, healthcheck=True):
    service = {
        **go_service(name),
        "environment": env,
    }
    if ports:
        service["ports"] = ports
    if depends_on_rabbit:
        service["depends_on"] = {"rabbitmq": {"condition": "service_healthy"}}
    if healthcheck:
        service["healthcheck"] = ready_healthcheck()
    service["networks"] = [NETWORK]
    return service


def watchdogs(cfg, monitored, routers):
    """Three fixed bully-election replicas (M1: the count is not
    configurable). They monitor every worker/gateway/router over UDP pongs
    (port 9100) and reach each other over distri_net on port 9101; the leader
    restarts dead nodes through the Docker socket, so only they mount it.
    They do not touch RabbitMQ, so they start independently."""
    peers = "watchdog_1:9101,watchdog_2:9101,watchdog_3:9101"
    nodes = ",".join(f"{name}:9100" for name in monitored)
    # image downloads can legitimately take long: those nodes get a wider
    # stalled window than the rest of the pipeline.
    image_window = cfg["WD_IMAGES_DOWNLOADER_WINDOW"]
    image_nodes = [name for name in monitored if name.startswith("images_downloader")]
    node_windows = ",".join(f"{name}={image_window}" for name in image_nodes)
    watchdog_env = [
        "WD_ID=0",
        f"WD_PEERS={peers}",
        f"WD_NODES={nodes}",
        f"WD_RECONNECT_INTERVAL={cfg['WD_RECONNECT_INTERVAL']}",
        f"WD_TCP_KEEPALIVE={cfg['WD_TCP_KEEPALIVE']}",
        f"WD_ELECTION_TIMEOUT={cfg['WD_ELECTION_TIMEOUT']}",
        f"WD_REJOIN_OBSERVER_PERIOD={cfg['WD_REJOIN_OBSERVER_PERIOD']}",
        f"WD_PING_INTERVAL={cfg['WD_PING_INTERVAL']}",
        f"WD_PING_TIMEOUT={cfg['WD_PING_TIMEOUT']}",
        f"WD_MISSED_PINGS={cfg['WD_MISSED_PINGS']}",
        f"WD_NO_PROGRESS_WINDOW={cfg['WD_NO_PROGRESS_WINDOW']}",
        f"WD_START_GRACE={cfg['WD_START_GRACE']}",
        f"WD_RESTART_COOLDOWN={cfg['WD_RESTART_COOLDOWN']}",
        f"WD_MAX_RESTART_ATTEMPTS={cfg['WD_MAX_RESTART_ATTEMPTS']}",
        f"WD_FAIL_BACKOFF={cfg['WD_FAIL_BACKOFF']}",
        "WD_CONTROL_PORT=9101",
        "LOG_LEVEL=info",
    ]
    if node_windows:
        watchdog_env.insert(-2, f"WD_NODE_WINDOWS={node_windows}")
    services = {}
    for i in (1, 2, 3):
        env = list(watchdog_env)
        env[0] = f"WD_ID={i}"
        service = node("watchdog", env, ports=None, depends_on_rabbit=False, healthcheck=True)
        service["container_name"] = f"watchdog_{i}"
        service["volumes"] = ["/var/run/docker.sock:/var/run/docker.sock"]
        service["depends_on"] = {r: {"condition": "service_healthy"} for r in routers}
        services[f"watchdog_{i}"] = service
    return services


def rabbitmq():
    return {
        "build": {"context": "./src", "dockerfile": "rabbitmq/Dockerfile"},
        "container_name": "rabbitmq",
        "hostname": "rabbitmq",
        "ports": ["5672:5672", "15672:15672"],
        "healthcheck": {
            "test": FlowSeq(["CMD", "rabbitmq-diagnostics", "-q", "check_port_connectivity"]),
            "interval": "5s",
            "timeout": "5s",
            "retries": 5,
        },
        "networks": [NETWORK],
    }


def router(replica_id, gateway_addrs, build_image=False):
    name = f"router_{replica_id}"
    service = {
        **go_service("router"),
        "container_name": name,
        "environment": [
            "ROUTER_PORT=8000",
            f"REPLICA_ID={replica_id}",
            f"GATEWAY_HOSTS={','.join(gateway_addrs)}",
            "STATE_DIR=/var/lib/tp-state",
        ],
        "depends_on": [addr.split(":")[0] for addr in gateway_addrs],
        "healthcheck": ready_healthcheck(),
        "networks": [NETWORK],
    }
    if build_image:
        service["build"] = {"context": "./src"}
        service["pull_policy"] = "missing"
        service["ports"] = ["8000:8000"]
    return service


def build_services(cfg):
    services = {"rabbitmq": rabbitmq()}

    gateways = [f"gateway_{i}" for i in range(1, cfg["GATEWAY_QUANTITY"] + 1)]
    gateway_addrs = []
    for i, name in enumerate(gateways, start=1):
        # gateways are only reachable through the router: no host ports, and
        # each one listens on its own internal port (8001, 8002, ...)
        port = 8000 + i
        gateway_addrs.append(f"{name}:{port}")
        services[name] = node("gateway", RABBIT_ENV + [
            f"GATEWAY_PORT={port}",
            f"GATEWAY_ID={name}",
            "ARTICLES_QUEUE=Articles",
            "RESULTS_EXCHANGE=results",
            "CONTROL_EXCHANGE=gateway_control",
            f"PARSER_QUANTITY={cfg['PARSER_QUANTITY']}",
        ])

    routers = [f"router_{i}" for i in range(1, cfg["ROUTER_QUANTITY"] + 1)]
    for i, name in enumerate(routers, start=1):
        services[name] = router(i, gateway_addrs, build_image=(i == 1))

    for i in range(1, cfg["PARSER_QUANTITY"] + 1):
        services[f"parser_{i}"] = node("parser", RABBIT_ENV + [
            "ARTICLES_QUEUE=Articles",
            "Q1_QUEUE=q1_results",
            "Q2_QUEUE=Bio",
            "Q3_QUEUE=Abstract",
            "Q2_RESULTS_QUEUE=q2_results",
            f"PARSER_QUANTITY={cfg['PARSER_QUANTITY']}",
            f"RESULTS_Q1_QUANTITY={cfg['RESULTS_Q1_QUANTITY']}",
            f"RESULTS_Q2_QUANTITY={cfg['RESULTS_Q2_QUANTITY']}",
            "SPLIT_WORDS_EXCHANGE=split_words",
            f"PARTITIONS_R={cfg['PARTITIONS_R']}",
            "TOP20_PREFIX=top20",
            f"TOP20_AMOUNT={cfg['PARTITIONS_R']}",
            "QUEUE_2020=2020",
            f"SUM_Q5_QUANTITY={cfg['SUM_Q5_QUANTITY']}",
            "QUEUE_2021=2021",
            f"FILTER_Q5_QUANTITY={cfg['FILTER_Q5_QUANTITY']}",
            f"REPLICA_ID={i}",
        ])

    for i in range(1, cfg["RESULTS_Q1_QUANTITY"] + 1):
        services[f"results_q1_{i}"] = node("results_q1", RABBIT_ENV + [
            "Q1_QUEUE=q1_results",
            "RESULTS_EXCHANGE=results",
            f"PARSER_QUANTITY={cfg['PARSER_QUANTITY']}",
            f"RESULTS_QUANTITY={cfg['RESULTS_Q1_QUANTITY']}",
            f"REPLICA_ID={i}",
        ])

    for i in range(1, cfg["TOKENIZER_QUANTITY"] + 1):
        services[f"tokenizer_{i}"] = node("tokenizer", RABBIT_ENV + [
            "ABSTRACT_QUEUE=Abstract",
            "WORDS_Q3_QUEUE=words.split_words",
            "WORDS_Q4_QUEUE=words.sum_q4",
            "WORDS_Q5_QUEUE=words.count_words",
            f"SPLIT_WORDS_QUANTITY={cfg['SPLIT_WORDS_QUANTITY']}",
            f"SUM_Q4_QUANTITY={cfg['SUM_Q4_QUANTITY']}",
            f"COUNT_WORDS_QUANTITY={cfg['COUNT_WORDS_QUANTITY']}",
            f"REPLICA_ID={i}",
        ])

    for i in range(1, cfg["IMAGES_DOWNLOADER_QUANTITY"] + 1):
        services[f"images_downloader_{i}"] = node("images_downloader", RABBIT_ENV + [
            "IMAGES_QUEUE=Bio",
            "Q2_RESULTS_QUEUE=q2_results",
            f"RESULTS_Q2_QUANTITY={cfg['RESULTS_Q2_QUANTITY']}",
            f"REPLICA_ID={i}",
            "IMAGES_DOWNLOADER_PREFIX=images_downloader",
            "LOG_LEVEL=info",
            "USER_AGENT=WikimediaArticleAnalysisBot/1.0 (contact@fiuba.uba.ar)",
            f"MOCK_IMAGE_DOWNLOAD={cfg['MOCK_IMAGE_DOWNLOAD']}",
        ])

    for i in range(1, cfg["RESULTS_Q2_QUANTITY"] + 1):
        services[f"results_q2_{i}"] = node("results_q2", RABBIT_ENV + [
            "Q2_RESULTS_QUEUE=q2_results",
            "RESULTS_EXCHANGE=results",
            f"PARSER_QUANTITY={cfg['PARSER_QUANTITY']}",
            f"RESULTS_QUANTITY={cfg['RESULTS_Q2_QUANTITY']}",
            f"REPLICA_ID={i}",
        ])

    for i in range(1, cfg["SPLIT_WORDS_QUANTITY"] + 1):
        services[f"split_words_{i}"] = node("split_words", RABBIT_ENV + [
            "WORDS_EXCHANGE=Words",
            "SPLIT_WORDS_EXCHANGE=split_words",
            f"PARTITIONS_R={cfg['PARTITIONS_R']}",
            f"PARSER_QUANTITY={cfg['PARSER_QUANTITY']}",
            f"REPLICA_ID={i}",
        ])

    r = cfg["PARTITIONS_R"]
    for j in range(r):
        services[f"words_shared_{j + 1}"] = node("words_shared", RABBIT_ENV + [
            f"PARTITION_ID={j}",
            f"PARTITIONS_R={r}",
            f"REPLICA_ID={j + 1}",
            f"QUEUE_NAME=q3_{j}",
            "SPLIT_WORDS_EXCHANGE=split_words",
            f"PARSER_QUANTITY={cfg['PARSER_QUANTITY']}",
            "RESULTS_EXCHANGE=results",
        ])

    for i in range(1, cfg["SUM_Q4_QUANTITY"] + 1):
        services[f"sum_q4_{i}"] = node("sum_q4", RABBIT_ENV + [
            "WORDS_EXCHANGE=Words",
            "WORDS_QUEUE=words.sum_q4",
            "TOP20_PREFIX=top20",
            f"TOP20_AMOUNT={r}",
            "SUM_PREFIX=sum_q4",
            f"PARSER_QUANTITY={cfg['PARSER_QUANTITY']}",
            f"REPLICA_ID={i}",
            "LOG_LEVEL=info",
        ])

    for j in range(r):
        services[f"top20_reducer_{j + 1}"] = node("top20_reducer", RABBIT_ENV + [
            f"REPLICA_ID={j + 1}",
            "TOP20_PREFIX=top20",
            f"PARSER_QUANTITY={cfg['PARSER_QUANTITY']}",
            "JOIN_PREFIX=top20_join",
            f"JOIN_AMOUNT={cfg['TOP20_JOINER_QUANTITY']}",
            "LOG_LEVEL=info",
        ])

    for i in range(1, cfg["TOP20_JOINER_QUANTITY"] + 1):
        services[f"top20_joiner_{i}"] = node("top20_joiner", RABBIT_ENV + [
            f"REPLICA_ID={i}",
            "JOIN_PREFIX=top20_join",
            "RESULTS_EXCHANGE=results",
            f"TOP20REDUCERS_AMOUNT={r}",
            "LOG_LEVEL=info",
        ])

    for i in range(1, cfg["COUNT_WORDS_QUANTITY"] + 1):
        services[f"count_words_{i}"] = node("count_words", RABBIT_ENV + [
            "WORDS_EXCHANGE=Words",
            "WORDS_QUEUE=words.count_words",
            "QUEUE_2020=2020",
            "QUEUE_2021=2021",
            f"SUM_Q5_QUANTITY={cfg['SUM_Q5_QUANTITY']}",
            f"FILTER_Q5_QUANTITY={cfg['FILTER_Q5_QUANTITY']}",
            "COUNT_WORDS_PREFIX=count_words",
            f"PARSER_QUANTITY={cfg['PARSER_QUANTITY']}",
            f"REPLICA_ID={i}",
            "LOG_LEVEL=info",
        ])

    for i in range(1, cfg["SUM_Q5_QUANTITY"] + 1):
        services[f"sum_q5_{i}"] = node("sum_q5", RABBIT_ENV + [
            "QUEUE_2020=2020",
            "JOIN_PREFIX=agg",
            f"SUM_QUANTITY={cfg['SUM_Q5_QUANTITY']}",
            f"JOIN_QUANTITY={cfg['AVG_JOINER_QUANTITY']}",
            f"PARSER_QUANTITY={cfg['PARSER_QUANTITY']}",
            "LOG_LEVEL=info",
            f"REPLICA_ID={i}",
        ])

    for i in range(1, cfg["AVG_JOINER_QUANTITY"] + 1):
        services[f"avg_joiner_{i}"] = node("avg_joiner", RABBIT_ENV + [
            "JOIN_PREFIX=agg",
            "PROMEDIO_EXCHANGE=promedio",
            f"SUM_QUANTITY={cfg['SUM_Q5_QUANTITY']}",
            "LOG_LEVEL=info",
            f"REPLICA_ID={i}",
        ])

    for i in range(1, cfg["FILTER_Q5_QUANTITY"] + 1):
        services[f"filter_q5_{i}"] = node("filter_q5", RABBIT_ENV + [
            "QUEUE_2021=2021",
            "PROMEDIO_EXCHANGE=promedio",
            "RESULTS_EXCHANGE=results",
            f"FILTER_QUANTITY={cfg['FILTER_Q5_QUANTITY']}",
            f"PARSER_QUANTITY={cfg['PARSER_QUANTITY']}",
            f"REPLICA_ID={i}",
            "LOG_LEVEL=info",
        ])

    # startup chain: nodes -> gateways -> routers -> clients. A gateway starts
    # only once every node is healthy (ready to consume), so no client can
    # send data before the pipeline is up.
    healthy = {"condition": "service_healthy"}
    nodes = [n for n in services if n not in gateways and n not in routers]
    for name in gateways:
        services[name]["depends_on"] = {n: dict(healthy) for n in nodes}
    for rname in routers:
        services[rname]["depends_on"] = {name: dict(healthy) for name in gateways}
    router_hosts = ",".join(f"{rname}:8000" for rname in routers)
    router_and_wd_deps = {
        **{rname: dict(healthy) for rname in routers},
        "watchdog_1": dict(healthy),
        "watchdog_2": dict(healthy),
        "watchdog_3": dict(healthy),
    }
    for i in range(1, cfg["CLIENT_QUANTITY"] + 1):
        data_dir = cfg.get(f"CLIENT_{i}_DATA_DIR") or cfg["CLIENT_DATA_DIR"]
        client = node("client", [
            f"ROUTER_HOST={router_hosts}",
            "ROUTER_PORT=8000",
            f"DATA_DIR={data_dir}",
            "OUTPUT_DIR=/output",
            "BATCH_SIZE=500",
        ], ports=None, depends_on_rabbit=False, healthcheck=False)
        # each client gets its own output directory so their CSVs never collide
        client["container_name"] = f"client_{i}"
        client["volumes"] = ["./datasets:/data:ro", f"./output/client_{i}:/output:rw"]
        client["depends_on"] = dict(router_and_wd_deps)
        services[f"client_{i}"] = client

    if cfg["CHAOS_MONKEY_QUANTITY"] >= 1:
        chaos_env = [
            "DOCKER_SOCKET=/var/run/docker.sock",
            f"CHAOS_INTERVAL={cfg['CHAOS_INTERVAL']}",
            f"CHAOS_INITIAL_DELAY={cfg['CHAOS_INITIAL_DELAY']}",
            f"CHAOS_COOLDOWN={cfg['CHAOS_COOLDOWN']}",
            f"CHAOS_SIGNAL={cfg['CHAOS_SIGNAL']}",
            "CHAOS_CONTROL_PORT=9090",
            f"CHAOS_EXCLUDE={cfg['CHAOS_EXCLUDE']}",
        ]
        if cfg["CHAOS_TARGETS"]:
            chaos_env.append(f"CHAOS_TARGETS={cfg['CHAOS_TARGETS']}")
        chaos = node(
            "chaos_monkey",
            chaos_env,
            ports=None,
            depends_on_rabbit=False,
            healthcheck=True,
        )
        chaos["container_name"] = "chaos_monkey"
        chaos["volumes"] = ["/var/run/docker.sock:/var/run/docker.sock"]
        chaos["depends_on"] = dict(router_and_wd_deps)
        services["chaos_monkey"] = chaos

    # monitored targets: every worker plus the routers, with stable container
    # names (the watchdog restarts them by name). rabbitmq, clients and the
    # chaos monkey are not monitored, and no target mounts the Docker socket.
    excluded = {"rabbitmq", "chaos_monkey"}
    monitored = sorted(
        name for name in services
        if name not in excluded
        and not name.startswith(("client_", "watchdog_"))
    )
    for name in monitored:
        services[name]["container_name"] = name
        services[name]["environment"] += [
            f"WD_NODE_ID={name}",
            "WD_PONG_PORT=9100",
        ]
        if cfg.get("DUP_INJECT_RATE"):
            services[name]["environment"].append(f"DUP_INJECT_RATE={cfg['DUP_INJECT_RATE']}")

    services.update(watchdogs(cfg, monitored, routers))

    return services


def separate_services(text):
    """Insert a blank line between top-level service blocks (keys at two
    spaces of indentation), like the hand-written compose."""
    out = []
    seen_first = False
    for line in text.split("\n"):
        if re.match(r"^  [\w-]+:$", line):
            if seen_first:
                out.append("")
            seen_first = True
        out.append(line)
    return "\n".join(out)


def main():
    env_path = sys.argv[1] if len(sys.argv) > 1 else ".env"
    out_path = sys.argv[2] if len(sys.argv) > 2 else "docker-compose.yaml"

    cfg = load_config(env_path)
    compose = {
        "services": build_services(cfg),
        "networks": {NETWORK: {"driver": "bridge"}},
    }
    text = yaml.dump(compose, Dumper=ComposeDumper, sort_keys=False, default_flow_style=False, width=120)
    with open(out_path, "w") as f:
        f.write(separate_services(text))

    counts = ", ".join(f"{k.split('_QUANTITY')[0]}={cfg[k]}" for k in DEFAULTS if k.endswith("QUANTITY"))
    print(f"wrote {out_path} from {env_path}: {counts}, PARTITIONS_R={cfg['PARTITIONS_R']}")


if __name__ == "__main__":
    main()
