import importlib.util
from pathlib import Path

spec = importlib.util.spec_from_file_location(
    "check_hygiene", Path(__file__).parent.parent / "scripts" / "check_hygiene.py"
)
h = importlib.util.module_from_spec(spec)
spec.loader.exec_module(h)


def test_secret_files_are_flagged_but_env_example_is_not():
    assert h.check_paths([".env.example", "config.yaml"]) == []
    assert len(h.check_paths([".env", "keys/server.pem", "deploy.key"])) == 3


def test_secret_content_is_flagged():
    fake_aws = "AKIA" + "ABCDEFGHIJKLMNOP"
    fake_salt = "WIKIPULSE_SALT=" + "0123456789abcdef0123"
    ok = {"a.py": "x = 1", ".env.example": "WIKIPULSE_SALT=change-me"}
    assert h.check_contents(ok) == []
    assert len(h.check_contents({"a.py": fake_aws, "b.txt": fake_salt})) == 2
