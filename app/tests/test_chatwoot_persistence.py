"""Chatwoot stores and fail-closed Redis readiness, without a Docker dependency."""
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

import yaml

ROOT = Path(os.environ.get("WPP_REPO_ROOT", Path(__file__).resolve().parents[2]))


class ChatwootPersistenceTests(unittest.TestCase):
    def test_project_scoped_stores_and_redis_gate(self):
        config = yaml.safe_load((ROOT / "docker-compose.yml").read_text())
        services = config["services"]
        redis = services["chatwoot-redis"]
        self.assertEqual(redis["command"], ["redis-server", "--appendonly", "yes", "--appendfsync", "everysec"])
        self.assertEqual(redis["volumes"], ["chatwoot_redis_data:/data"])
        for name in ("chatwoot_redis_data", "chatwoot_storage"):
            self.assertIn(name, config["volumes"])
            self.assertFalse(config["volumes"][name])  # No global name or external adoption.
        redaction = "./chatwoot/config/initializers/wpp_phone_log_redaction.rb:/app/config/initializers/wpp_phone_log_redaction.rb:ro"
        for name in ("chatwoot", "chatwoot-sidekiq"):
            service = services[name]
            self.assertEqual(service["volumes"], ["chatwoot_storage:/app/storage", redaction])
            self.assertEqual(service["depends_on"]["chatwoot-redis"], {"condition": "service_healthy"})
            self.assertEqual(service["depends_on"]["chatwoot-prepare"], {"condition": "service_completed_successfully"})
            self.assertEqual(service["depends_on"]["chatwoot-postgres"], {"condition": "service_healthy"})
            self.assertNotIn("ports", service)
            self.assertEqual(service["networks"], ["wpp-net"])
        self.assertNotIn("ports", redis)
        self.assertEqual(redis["networks"], ["wpp-net"])
        # Preparing schema does not need storage or a new Redis readiness contract.
        self.assertEqual(services["chatwoot-prepare"]["volumes"], ["./chatwoot/scripts/prepare_guard.rb:/app/scripts/prepare_guard.rb:ro", redaction])
        self.assertEqual(services["chatwoot-prepare"]["depends_on"]["chatwoot-redis"], {"condition": "service_started"})

    def test_health_accepts_only_successful_pong(self):
        config = yaml.safe_load((ROOT / "docker-compose.yml").read_text())
        health = config["services"]["chatwoot-redis"]["healthcheck"]
        self.assertEqual(health["test"][0], "CMD-SHELL")
        self.assertEqual((health["interval"], health["timeout"], health["retries"], health["start_period"]),
                         ("5s", "3s", 12, "60s"))
        command = health["test"][1].replace("$$", "$")  # Compose interpolation.
        cases = [("PONG", 0, True), ("PONG", 1, False), ("LOADING Redis is loading the dataset", 0, False),
                 ("MISCONF Redis cannot persist", 0, False), ("ERR synthetic", 0, False),
                 ("", 0, False), ("PONG extra", 0, False), (" PONG", 0, False)]
        with tempfile.TemporaryDirectory() as directory:
            fake = Path(directory) / "redis-cli"
            fake.write_text('#!/bin/sh\n[ "$*" = "--raw ping" ] || exit 99\nprintf "%s\\n" "$T7_REPLY"\nexit "$T7_RC"\n')
            fake.chmod(0o755)
            for reply, rc, expected in cases:
                with self.subTest(reply=reply, rc=rc):
                    result = subprocess.run(["/bin/sh", "-c", command], capture_output=True, timeout=5,
                                            env=os.environ | {"PATH": directory + os.pathsep + os.defpath,
                                                              "T7_REPLY": reply, "T7_RC": str(rc)})
                    self.assertEqual(result.returncode == 0, expected)
        self.assertEqual(len(cases), 8)

    def test_upgrade_is_not_automatic_volume_migration(self):
        source = (ROOT / "docs/chatwoot-persistence-runbook.md").read_text()
        for required in ("não migra", "docker inspect", "docker cp", "chatwoot_redis_data", "chatwoot_storage",
                         "restauração", "rollback", "everysec", "LOADING", "MISCONF"):
            self.assertIn(required, source)
        for required in ("Docker não renomeia volumes", "<COMPOSE_PROJECT_NAME>_chatwoot_redis_data",
                         "<COMPOSE_PROJECT_NAME>_chatwoot_storage", "Compose NÃO protege contra adoção errada",
                         "UID/GID/modos"):
            self.assertIn(required, source)
        for path in ("AGENTS.md", "README.md"):
            instructions = (ROOT / path).read_text()
            self.assertIn("runbook de persistência ANTES do primeiro up deste release", instructions)
            self.assertIn("--check-volumes falha até os dois stores novos existirem", instructions)
        self.assertIn("volume inspect` dos oito nomes exatos", (ROOT / "AGENTS.md").read_text())
