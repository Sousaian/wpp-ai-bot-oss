"""T7 preflight: Chatwoot Redis AOF and uploads mounts over sanitized in-memory
Compose-resolved models. No Docker, network, subprocess or real configuration."""
import contextlib
from copy import deepcopy
import importlib.util
import io
import json
import os
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest import mock

import yaml

ROOT = Path(os.environ.get("WPP_REPO_ROOT", Path(__file__).resolve().parents[2]))
PROJECT = "t7-unit"
REDACTION = {"type": "bind", "source": "/synthetic/chatwoot/config/initializers/wpp_phone_log_redaction.rb",
             "target": "/app/config/initializers/wpp_phone_log_redaction.rb", "read_only": True, "bind": {}}
STORAGE = {"type": "volume", "source": "chatwoot_storage", "target": "/app/storage", "volume": {}}
REDIS_DATA = {"type": "volume", "source": "chatwoot_redis_data", "target": "/data", "volume": {}}
COMMAND = ["redis-server", "--appendonly", "yes", "--appendfsync", "everysec"]


def load():
    spec = importlib.util.spec_from_file_location("t7_preflight", ROOT / "scripts/release_preflight.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def baseline() -> dict:
    """Shape of `docker compose config --format json` for the supported release."""
    return {
        "name": PROJECT,
        "services": {
            "chatwoot-redis": {"command": list(COMMAND), "volumes": [dict(REDIS_DATA)]},
            "chatwoot": {"command": ["bundle", "exec", "rails", "s", "-p", "3000", "-b", "0.0.0.0"],
                         "volumes": [dict(STORAGE), dict(REDACTION)]},
            "chatwoot-sidekiq": {"command": ["bundle", "exec", "sidekiq", "-C", "config/sidekiq.yml"],
                                 "volumes": [dict(STORAGE), dict(REDACTION)]},
        },
        "volumes": {key: {"name": PROJECT + "_" + key} for key in ("chatwoot_redis_data", "chatwoot_storage")},
    }


def edit(change):
    model = baseline()
    change(model)
    return model


def redis(change):
    return edit(lambda m: change(m["services"]["chatwoot-redis"]))


class ChatwootPersistencePreflightTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.module = load()

    def test_fixture_mirrors_release_compose(self):
        # Drift guard: the in-memory baseline describes the versioned base file.
        source = yaml.safe_load((ROOT / "docker-compose.yml").read_text())["services"]
        self.assertEqual(source["chatwoot-redis"]["command"], COMMAND)
        self.assertNotIn("entrypoint", source["chatwoot-redis"])
        self.assertNotIn("working_dir", source["chatwoot-redis"])
        self.assertEqual(source["chatwoot-redis"]["volumes"], ["chatwoot_redis_data:/data"])
        for name in ("chatwoot", "chatwoot-sidekiq"):
            self.assertEqual(source[name]["volumes"][0], "chatwoot_storage:/app/storage")
            for key in ("tmpfs", "volumes_from", "configs", "secrets"):
                self.assertNotIn(key, source[name])

    def test_redis_effective_command_matrix(self):
        valid = [
            ("baseline", baseline()),
            ("pairs_reordered", redis(lambda s: s.update(command=["redis-server", "--appendfsync", "everysec",
                                                                  "--appendonly", "yes"]))),
            ("entrypoint_null", redis(lambda s: s.update(entrypoint=None))),
            ("working_dir_data", redis(lambda s: s.update(working_dir="/data"))),
            ("unrelated_tmpfs", redis(lambda s: s.update(tmpfs=["/tmp"]))),
            ("local_driver_labels", edit(lambda m: m["volumes"]["chatwoot_redis_data"].update(
                driver="local", labels={"t7.synthetic": "1"}))),
        ]
        commands = [
            None, [], "redis-server --appendonly yes --appendfsync everysec", ["redis-server"],
            ["redis-server", "--appendonly", "no", "--appendfsync", "everysec"],
            ["redis-server", "--appendonly", "yes", "--appendfsync", "always"],
            ["redis-server", "--appendonly", "yes", "--appendfsync", "no"],
            ["redis-server", "--appendonly", "yes"],
            ["redis-server", "--appendonly", "yes", "--appendonly", "yes"],
            ["redis-server", "--appendonly", "yes", "--appendfsync", "everysec", "--appendonly", "no"],
            ["redis-server", "--appendonly", "yes", "--appendfsync", "everysec", "--dir", "/tmp"],
            ["redis-server", "--appendonly", "yes", "--appendfsync", "everysec", "--appenddirname", "x"],
            ["redis-server", "--appendonly", "yes", "--appendfsync", "everysec", "--save", ""],
            ["redis-server", "/synthetic/redis.conf", "--appendonly", "yes", "--appendfsync", "everysec"],
            ["redis-server", "--appendonly=yes", "--appendfsync=everysec"],
            ["sh", "--appendonly", "yes", "--appendfsync", "everysec"],
            ["redis-server", "--appendonly", "yes", "--appendfsync", 1],
        ]
        invalid = [("command_%d" % i, redis(lambda s, c=c: s.update(command=c))) for i, c in enumerate(commands)]
        invalid += [("command_absent", redis(lambda s: s.pop("command")))]
        for value in (["sh", "-c"], [], ["docker-entrypoint.sh"], "redis-server"):
            invalid.append(("entrypoint_" + repr(value), redis(lambda s, v=value: s.update(entrypoint=v))))
        invalid += [("working_dir_tmp", redis(lambda s: s.update(working_dir="/tmp"))),
                    ("service_absent", edit(lambda m: m["services"].pop("chatwoot-redis"))),
                    ("service_invalid", edit(lambda m: m["services"].update({"chatwoot-redis": []})))]
        invalid += self.store_mutations("chatwoot-redis", "chatwoot_redis_data", "/data")
        for label, model in valid:
            with self.subTest(case=label):
                self.assertTrue(self.module.chatwoot_redis_persistence_safe(model))
        for label, model in invalid:
            with self.subTest(case=label):
                self.assertFalse(self.module.chatwoot_redis_persistence_safe(model))
        # 17 commands + absent + 4 entrypoints + working_dir + 2 service shapes + 32 store mutations.
        self.assertEqual((len(valid), len(invalid)), (6, 57))

    def store_mutations(self, service, source, path):
        """Shadowing/conflict mutations shared by Redis /data and uploads mounts."""
        def svc(change):
            return edit(lambda m: change(m["services"][service]))
        def mount(**fields):
            return svc(lambda s: s["volumes"].__setitem__(0, {**s["volumes"][0], **fields}))
        def extra(entry):
            return svc(lambda s: s["volumes"].append(entry))
        cases = [
            ("tmpfs_exact", svc(lambda s: s.update(tmpfs=[path]))),
            ("tmpfs_options", svc(lambda s: s.update(tmpfs=[path + ":size=1m,mode=1777"]))),
            ("tmpfs_nested", svc(lambda s: s.update(tmpfs=[path + "/nested"]))),
            ("tmpfs_unnormalized", svc(lambda s: s.update(tmpfs=["/" + path + "/."]))),
            ("tmpfs_string", svc(lambda s: s.update(tmpfs=path))),
            ("tmpfs_invalid", svc(lambda s: s.update(tmpfs=[None]))),
            ("mount_type_tmpfs", mount(type="tmpfs", source="", volume=None, tmpfs={})),
            ("mount_type_bind", mount(type="bind", source="/synthetic/host", volume=None, bind={})),
            ("mount_other_volume", mount(source="other_store")),
            ("mount_read_only", mount(read_only=True)),
            ("mount_subpath", mount(volume={"subpath": "nested"})),
            ("mount_nocopy", mount(volume={"nocopy": True})),
            ("mount_trailing_slash", mount(target=path + "/")),
            ("mount_missing", svc(lambda s: s["volumes"].pop(0))),
            ("mounts_absent", svc(lambda s: s.pop("volumes"))),
            ("mounts_invalid", svc(lambda s: s.update(volumes=None))),
            ("mount_short_syntax", svc(lambda s: s["volumes"].__setitem__(0, source + ":" + path))),
            ("duplicate_store", extra(dict(STORAGE if source == "chatwoot_storage" else REDIS_DATA))),
            ("nested_tmpfs_mount", extra({"type": "tmpfs", "target": path + "/nested", "tmpfs": {}})),
            ("nested_bind", extra({"type": "bind", "source": "/synthetic/host", "target": path + "/x"})),
            ("unnormalized_bind", extra({"type": "bind", "source": "/synthetic/host",
                                         "target": "/x/.." + path})),
            ("volumes_from", svc(lambda s: s.update(volumes_from=["service:other"]))),
            ("config_target", svc(lambda s: s.update(configs=[{"source": "c", "target": path + "/c"}]))),
            ("config_default_target", svc(lambda s: s.update(configs=[{"source": path.lstrip("/")}]))),
            ("secret_relative_escape", svc(lambda s: s.update(secrets=[{"source": "s",
                                                                       "target": "../.." + path}]))),
            ("secret_invalid", svc(lambda s: s.update(secrets=["s"]))),
            ("definition_external", edit(lambda m: m["volumes"][source].update(external=True))),
            ("definition_foreign_name", edit(lambda m: m["volumes"][source].update(name="other_" + source))),
            ("definition_driver_opts", edit(lambda m: m["volumes"][source].update(
                driver_opts={"type": "none", "o": "bind", "device": "/synthetic/host"}))),
            ("definition_driver", edit(lambda m: m["volumes"][source].update(driver="synthetic"))),
            ("definition_missing", edit(lambda m: m["volumes"].pop(source))),
            ("definitions_absent", edit(lambda m: m.pop("volumes"))),
        ]
        self.assertEqual(len(cases), 32)
        return cases

    def test_uploads_mount_matrix(self):
        valid = [
            ("baseline", baseline()),
            # Documented: remote Active Storage does not remove the mount contract.
            ("remote_active_storage_env", edit(lambda m: m["services"]["chatwoot"].update(
                environment={"ACTIVE_STORAGE_SERVICE": "synthetic_remote"}))),
            ("unrelated_tmpfs_and_config", edit(lambda m: m["services"]["chatwoot-sidekiq"].update(
                tmpfs=["/tmp", "/app/storagex"], configs=[{"source": "c", "target": "/etc/t7"}],
                secrets=[{"source": "s"}]))),
            ("sibling_path_unrelated_bind", edit(lambda m: m["services"]["chatwoot"]["volumes"].append(
                {"type": "bind", "source": "/synthetic/host", "target": "/app/storage-sibling"}))),
        ]
        invalid = [("service_absent_" + name, edit(lambda m, n=name: m["services"].pop(n)))
                   for name in ("chatwoot", "chatwoot-sidekiq")]
        for name in ("chatwoot", "chatwoot-sidekiq"):
            invalid += [(name + "_" + label, model)
                        for label, model in self.store_mutations(name, "chatwoot_storage", "/app/storage")]
        for label, model in valid:
            with self.subTest(case=label):
                self.assertTrue(self.module.chatwoot_storage_mounts_safe(model))
                self.assertTrue(self.module.chatwoot_redis_persistence_safe(model))
        for label, model in invalid:
            with self.subTest(case=label):
                self.assertFalse(self.module.chatwoot_storage_mounts_safe(model))
        self.assertEqual((len(valid), len(invalid)), (4, 66))

    def test_storage_mutation_does_not_cross_contracts(self):
        # Each contract stays independent: uploads breakage is not a Redis failure.
        model = edit(lambda m: m["services"]["chatwoot"].update(tmpfs=["/app/storage"]))
        self.assertTrue(self.module.chatwoot_redis_persistence_safe(model))
        model = redis(lambda s: s.update(command=COMMAND[:3]))
        self.assertTrue(self.module.chatwoot_storage_mounts_safe(model))

    def test_every_resolved_model_is_checked_with_fixed_diagnostics(self):
        sentinel = "T7_FIXTURE_VALUE_DO_NOT_PRINT"
        broken = {
            "CHATWOOT_REDIS_PERSISTENCE": redis(lambda s: s.update(command=["redis-server", sentinel])),
            "CHATWOOT_STORAGE_MOUNT": edit(lambda m: m["services"]["chatwoot-sidekiq"].update(
                tmpfs=["/app/storage:" + sentinel])),
        }
        reasons = {"CHATWOOT_REDIS_PERSISTENCE": "chatwoot_redis_aof_contract_required",
                   "CHATWOOT_STORAGE_MOUNT": "chatwoot_storage_mount_shadowed_or_missing"}
        clean = self.module.chatwoot_persistence_checks((baseline(), baseline(), baseline()))
        self.assertEqual(clean, [(key, True, reasons[key]) for _ in range(3) for key in reasons])
        for key, bad in broken.items():
            for index in range(3):  # effective (all profiles), explicit default, deploy default
                with self.subTest(key=key, model=index):
                    models = [baseline(), baseline(), baseline()]
                    models[index] = deepcopy(bad)
                    before = deepcopy(models)
                    results = self.module.chatwoot_persistence_checks(tuple(models))
                    self.assertEqual(models, before)  # Read-only over the model.
                    failed = [(k, r) for k, ok, r in results if not ok]
                    self.assertEqual(failed, [(key, reasons[key])])
                    self.assertEqual([i for i, (k, ok, _) in enumerate(results) if not ok],
                                     [2 * index + (key == "CHATWOOT_STORAGE_MOUNT")])
                    self.assertNotIn(sentinel, repr(results))

    def test_non_mapping_models_fail_closed(self):
        for model in ({}, {"services": None}, {"services": []}, {"services": {}, "volumes": []}):
            with self.subTest(model=model):
                self.assertFalse(self.module.chatwoot_redis_persistence_safe(model))
                self.assertFalse(self.module.chatwoot_storage_mounts_safe(model))


SENTINEL = "T7_FIXTURE_VALUE_DO_NOT_PRINT"
VERSION = "abcdef0"


def candidate() -> dict[str, str]:
    """Synthetic legacy/provisioning candidate; no real configuration."""
    mysql, postgres = SENTINEL + "_mysql", SENTINEL + "_postgres"
    return {
        "COMPOSE_PROJECT_NAME": PROJECT, "MYSQL_DATABASE": "t7db", "MYSQL_USER": "t7user",
        "MYSQL_PASSWORD": mysql, "MYSQL_ROOT_PASSWORD": SENTINEL + "_root",
        "DATABASE_URL": f"mysql+aiomysql://t7user:{mysql}@db:3306/t7db",
        "POSTGRES_DATABASE": "t7evo", "POSTGRES_USERNAME": "t7evo", "POSTGRES_PASSWORD": postgres,
        "AUTHENTICATION_API_KEY": SENTINEL + "_evolution", "EVOLUTION_API_KEY": SENTINEL + "_evolution",
        "DATABASE_CONNECTION_URI": f"postgresql://t7evo:{postgres}@evolution-postgres:5432/t7evo",
        "OPENROUTER_API_KEY": SENTINEL + "_llm", "EVOLUTION_API_URL": "http://evolution:8080",
        "CHATWOOT_DB_PASSWORD": SENTINEL + "_chatwoot_db", "CHATWOOT_SECRET_KEY": SENTINEL + "_skb",
        "CHATWOOT_FRONTEND_URL": "http://chatwoot.localhost", "CHATWOOT_MAILER_EMAIL": "t7@example.invalid",
        "CHATWOOT_BASE_URL": "http://chatwoot:3000", "CHATWOOT_API_TOKEN": SENTINEL + "_token",
        "CHATWOOT_ACCOUNT_ID": "1", "NGINX_CONF_PATH": "./nginx/nginx.dev.conf",
        "NGINX_BIND_ADDRESS": "127.0.0.1", "NGINX_HTTP_PORT": "8080", "NGINX_HTTPS_PORT": "8443",
        "DELIVERY_MODE": "direct", "DELIVERY_DISPATCH_ENABLED": "false", "DELIVERY_CUTOVER_EPOCH": "",
        "DELIVERY_WORKER_CODE_VERSION": VERSION, "INBOX_SCHEDULER_ENABLED": "false",
        "INBOX_TURN_PROCESSOR_ENABLED": "false", "PROVIDER_WEBHOOK_AUTH_MODE": "provisioning",
        "PROVIDER_CALLBACK_BASE_URL": "http://app:5000", "CHATWOOT_SAFE_FETCH_ALLOW_PRIVATE_NETWORK": "true",
    }


class PreflightMainChatwootPersistenceTests(unittest.TestCase):
    """Public main(): the two always-on keys fail closed with fixed diagnostics.

    In-process doubles only: Compose resolution, git/image lookups and release
    identity are replaced by synthetic resolved models; no subprocess is started.
    """
    BROKEN = {
        "CHATWOOT_REDIS_PERSISTENCE": ("chatwoot_redis_aof_contract_required",
            lambda m: m["services"]["chatwoot-redis"].update(
                command=["redis-server", "--appendonly", "yes", "--appendfsync", SENTINEL])),
        "CHATWOOT_STORAGE_MOUNT": ("chatwoot_storage_mount_shadowed_or_missing",
            lambda m: m["services"]["chatwoot-sidekiq"].update(tmpfs=["/app/storage:" + SENTINEL])),
    }

    @classmethod
    def setUpClass(cls):
        cls.module = load()

    def resolved(self, change=None) -> dict:
        values = candidate()
        model = baseline()
        services = model["services"]
        for name in self.module.PYTHON_SERVICES:
            services[name] = {"image": f"{PROJECT}-app:{VERSION}",
                              "environment": {"WPP_REQUIRE_IMAGE_VERSION": "true"}}
        services["chatwoot"]["environment"] = {"SECRET_KEY_BASE": values["CHATWOOT_SECRET_KEY"]}
        services["evolution"] = {"environment": {key: values[key] for key in
                                                 ("AUTHENTICATION_API_KEY", "DATABASE_CONNECTION_URI")}}
        services["nginx"] = {"ports": [{"target": port, "published": values[key], "host_ip": "127.0.0.1"}
                                       for port, key in ((80, "NGINX_HTTP_PORT"), (443, "NGINX_HTTPS_PORT"))]}
        if change:
            change(model)
        return model

    def run_main(self, models: dict) -> tuple[int, str]:
        module, values, calls = self.module, candidate(), []

        def compose_effective(path, extra_files, *, all_profiles=True):
            self.assertEqual(extra_files, [])
            return deepcopy(models["all_profiles" if all_profiles else "default"]), dict(values)

        def fake_run(command, **kwargs):
            calls.append(tuple(command[:3]))
            if command[:3] == ["docker", "image", "inspect"]:
                return SimpleNamespace(stdout=json.dumps({"org.opencontainers.image.revision": VERSION}))
            if command[:3] == ["git", "rev-parse", "--short"]:
                return SimpleNamespace(stdout=VERSION + "\n")
            raise AssertionError("unexpected external command")

        with tempfile.TemporaryDirectory() as directory:
            env_file = Path(directory) / "candidate.env"
            env_file.write_text("".join(f"{key}={value}\n" for key, value in values.items()))
            env_file.chmod(0o600)
            argv = ["release_preflight.py", str(env_file), "--expected-project", PROJECT, "--phase", "legacy"]
            stdout = io.StringIO()
            with mock.patch.multiple(module, compose_effective=compose_effective,
                                     deploy_config=lambda path: deepcopy(models["deploy"]), run=fake_run,
                                     clean_head=lambda *a, **k: None, verify_receipt=lambda *a, **k: None), \
                    mock.patch.object(sys, "argv", argv), mock.patch.dict(os.environ, {}, clear=True), \
                    contextlib.redirect_stdout(stdout):
                code = module.main()
        output = stdout.getvalue()
        self.assertNotIn(SENTINEL, output)
        self.assertEqual(set(calls), {("docker", "image", "inspect"), ("git", "rev-parse", "--short")})
        return code, output

    @staticmethod
    def failures(output: str) -> list[str]:
        return [line for line in output.splitlines() if line.startswith("PREFLIGHT_FAIL ")]

    def test_fixture_covers_required_keys(self):
        self.assertLessEqual(set(self.module.REQUIRED), set(candidate()))

    def test_main_compliant_models_pass(self):
        good = self.resolved()
        code, output = self.run_main({"all_profiles": good, "default": good, "deploy": good})
        self.assertEqual(self.failures(output), [], output)
        self.assertEqual(code, 0)
        self.assertRegex(output, r"PREFLIGHT_RESULT checks=\d+ failures=0\n")

    def test_main_fails_closed_with_stable_key_and_reason(self):
        for key, (reason, change) in self.BROKEN.items():
            # all-profiles only: proves main() checks a model the default/deploy comparison ignores.
            for scope, broken in (("all_profiles_only", ("all_profiles",)),
                                  ("every_model", ("all_profiles", "default", "deploy"))):
                with self.subTest(key=key, scope=scope):
                    models = {name: self.resolved(change if name in broken else None)
                              for name in ("all_profiles", "default", "deploy")}
                    code, output = self.run_main(models)
                    expected = [f"PREFLIGHT_FAIL {key} {reason}"] * len(broken)
                    self.assertEqual(self.failures(output), expected, output)
                    self.assertEqual(code, 1)
                    self.assertRegex(output, rf"PREFLIGHT_RESULT checks=\d+ failures={len(broken)}\n")


if __name__ == "__main__":
    unittest.main()
