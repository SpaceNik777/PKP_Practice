"""Run from any directory: python audit/run.py [--log /path/to/evidence.txt].

Requires Docker Compose (with !override support), Go and goose in PATH.
Every run uses a new project; cleaning up only deletes that project's data.
"""

import argparse
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import tempfile
import uuid


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--log", type=Path, help="write evidence to a new file")
    parser.add_argument("--race", action="store_true", help="run Go tests with the race detector (requires CGO/C compiler)")
    args = parser.parse_args()
    for cmd in ("docker", "go", "goose"):
        if not shutil.which(cmd):
            parser.error(f"not found on PATH: {cmd}")
    with args.log.open("x", encoding="utf-8") if args.log else open(os.devnull, "w") as log:
        audit(log, args.race)


def audit(log, race):
    root = Path(__file__).resolve().parents[1]
    project = f"pkp06audit-{uuid.uuid4().hex[:12]}"
    with socket.socket() as pg_socket, socket.socket() as kafka_socket:
        for sock in (pg_socket, kafka_socket):
            sock.bind(("127.0.0.1", 0))
        pg_port, kafka_port = (s.getsockname()[1] for s in (pg_socket, kafka_socket))
    env = os.environ.copy()
    for flag in ("CRASH_AFTER_DB_COMMIT", "FAIL_AFTER_PUBLISH", "ORDERFLOW_OUTBOX_BATCH", "ORDERFLOW_OUTBOX_LEASE"):
        env.pop(flag, None)
    dsn = f"postgres://orderflow:orderflow-local@127.0.0.1:{pg_port}/orderflow?sslmode=disable"
    env.update(PKP06_AUDIT_PG_PORT=str(pg_port), PKP06_AUDIT_KAFKA_PORT=str(kafka_port),
               ORDERFLOW_PG_DSN=dsn, ORDERFLOW_KAFKA_BROKERS=f"127.0.0.1:{kafka_port}",
               ORDERFLOW_TEST_DSN=dsn)
    compose = ["docker", "compose", "--env-file", os.devnull, "-p", project,
               "-f", "compose.yaml", "-f", "audit/compose.yaml"]

    def report(line):
        print(line, flush=True)
        print(line, file=log, flush=True)

    def require(ok, message):
        if not ok:
            raise RuntimeError(message)

    def run(*cmd, check=True):
        result = subprocess.run(cmd, cwd=root, env=env, stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT, encoding="utf-8", errors="replace", timeout=240)
        report("$ " + " ".join(map(str, cmd)))
        report(result.stdout.rstrip())
        if check:
            result.check_returncode()
        return result

    expected_ports = {"postgres": (pg_port, 5432), "kafka": (kafka_port, 19096)}
    config = json.loads(subprocess.check_output([*compose, "config", "--format", "json"], cwd=root, env=env))
    if config["name"] != project or set(config["services"]) != {"postgres", "kafka", "kafka-init"}:
        raise RuntimeError("unexpected Compose project or services")
    if any(v.get("external") or v["name"] != f"{project}_{k}"
           for defs in (config["networks"], config["volumes"]) for k, v in defs.items()):
        raise RuntimeError("resources must be project-scoped")
    for name, service in config["services"].items():
        ports = [(p["host_ip"], int(p["published"]), p["target"]) for p in service.get("ports", [])]
        mounts = [(v["type"], v["source"], v["target"]) for v in service.get("volumes", [])]
        expected_mounts = [("volume", "pgdata", "/var/lib/postgresql")] if name == "postgres" else []
        if (service.get("container_name") or service.get("network_mode") or service.get("volumes_from")
                or ports != ([("127.0.0.1", *expected_ports[name])] if name in expected_ports else [])
                or mounts != expected_mounts):
            raise RuntimeError(f"not an isolated service: {name}")

    with tempfile.TemporaryDirectory(prefix=project) as tmp:
        for binary, package, var in (("worker", "order-command-worker", "PKP06_AUDIT_WORKER"),
                                     ("relay", "outbox-relay", "PKP06_AUDIT_RELAY")):
            env[var] = str(Path(tmp) / (binary + (".exe" if os.name == "nt" else "")))
            run("go", "build", "-o", env[var], "./cmd/" + package)
        run("go", "version")
        run("goose", "-version")
        report(f"project={project} postgres=127.0.0.1:{pg_port} kafka=127.0.0.1:{kafka_port}")
        try:
            run(*compose, "up", "-d", "--wait", "--wait-timeout", "180", "postgres", "kafka")
            run(*compose, "run", "--rm", "--no-deps", "kafka-init")
            run("goose", "-dir", "migrations", "postgres", dsn, "up")
            run("go", "vet", "./...")
            # PG fixtures share tables; package tests run sequentially, before the live audit.
            test_flags = ["-race"] if race else []
            unit = run("go", "test", *test_flags, "-p", "1", "-count=1", "-v", "./...")
            require("--- PASS: TestHandleRollsBackWhenOutboxInsertFails" in unit.stdout and
                    "skip integration test:" not in unit.stdout, "database integration tests must not be skipped")
            run(*compose, "exec", "-T", "postgres", "createdb", "-U", "orderflow", "legacy_audit")
            legacy = dsn.replace("/orderflow?", "/legacy_audit?")
            def legacy_sql(*sql):
                return run(*compose, "exec", "-T", "postgres", "psql", "-XAt", "-v", "ON_ERROR_STOP=1",
                           "-U", "orderflow", "-d", "legacy_audit", *[x for s in sql for x in ("-c", s)]).stdout

            legacy_sql("CREATE TABLE orders (id text PRIMARY KEY); INSERT INTO orders VALUES ('legacy-a'), ('legacy-b');")
            guard = run("goose", "-dir", "migrations", "postgres", legacy, "up", check=False)
            require(guard.returncode != 0 and "SQLSTATE P0001" in guard.stdout, "legacy guard did not reject missing lines")
            state = legacy_sql("SELECT count(*) FROM orders", "SELECT count(*) FROM information_schema.columns WHERE table_name='orders' AND table_schema='public'", "SELECT to_regclass('outbox_messages') IS NULL")
            require(state.split() == ["2", "1", "t"], "legacy migration did not roll back cleanly")
            # Construct JSON inside PostgreSQL (no shell/Windows argument escaping).
            legacy_sql("ALTER TABLE orders ADD COLUMN lines jsonb",
                       "UPDATE orders SET lines=jsonb_build_array(jsonb_build_object('sku','ITEM-001','quantity', CASE WHEN id='legacy-a' THEN 1 ELSE 3 END,'unit_cents', CASE WHEN id='legacy-a' THEN 12900 ELSE 1500 END))")
            run("goose", "-dir", "migrations", "postgres", legacy, "up")
            rows = legacy_sql("SELECT id,status,version,total_cents,created_at IS NOT NULL FROM orders ORDER BY id",
                              "SELECT count(*) FROM pg_constraint WHERE conrelid='orders'::regclass AND conname='orders_total_cents_check' AND convalidated")
            require(rows.split() == ["legacy-a|PENDING|1|12900|t", "legacy-b|PENDING|1|4500|t", "1"], "unexpected migrated legacy state")

            # Separate fresh database for the live run, independent of unit-test residue.
            run(*compose, "exec", "-T", "postgres", "createdb", "-U", "orderflow", "delivery_audit")
            env["ORDERFLOW_PG_DSN"] = dsn.replace("/orderflow?", "/delivery_audit?")
            run("goose", "-dir", "migrations", "postgres", env["ORDERFLOW_PG_DSN"], "up")
            env["PKP06_AUDIT_LIVE"] = "1"
            run("go", "test", *test_flags, "-count=1", "-timeout", "150s", "-v", "./audit", "-run", "^TestDeliveryAudit$")
        except Exception:
            run(*compose, "logs", "--tail", "30", check=False)
            raise
        finally:
            run(*compose, "down", "--volumes", "--remove-orphans")


if __name__ == "__main__":
    main()
