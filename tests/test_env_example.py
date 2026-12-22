""".env.example lists every environment variable the repo reads, and the defaults agree (V3, V8).

The variables are found by reading the source, so a new ``os.environ.get("X")`` (or a ``${X}``
placeholder in a config file) without an entry in ``.env.example`` fails here, and so does an
entry nothing reads (such as the old ``AIRFLOW_CONN_*`` lines).
"""

from __future__ import annotations

import re
from collections.abc import Iterable
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
ENV_EXAMPLE = ROOT / ".env.example"

#: Python packages whose code reads the environment (tests are scanned for direct reads only).
CODE_DIRS = ("de_core", "e1", "de_assist", "streaming", "airflow", "migrations", "spark")
#: Config files that take ``${NAME}`` / ``${NAME:-default}`` placeholders.
CONFIG_GLOBS = (
    "docker-compose*.yml",
    "specs/**/*.yaml",
    "streaming/**/*.yaml",
    "streaming/**/*.json",
    "streaming/**/*.sh",
    "airflow/config/**/*.yaml",
)
#: Set by the platform, not by the user: the OS, CI, the postgres image, Spark.
NOT_OURS = {
    "USER",
    "HOSTNAME",
    "GITHUB_STEP_SUMMARY",
    "POSTGRES_USER",
    "POSTGRES_DB",
    "PYSPARK_SUBMIT_ARGS",
}

NAME = r"([A-Z][A-Z0-9]*_[A-Z0-9_]+|[A-Z]{2,})"
DIRECT = [
    re.compile(r"environ\.get\(\s*\"" + NAME + r"\""),
    re.compile(r"environ\[\s*\"" + NAME + r"\"\s*\]"),
    re.compile(r"getenv\(\s*\"" + NAME + r"\""),
]
#: Names held in constants or tuples and read through a mapping (``ENV_SALT = "E1_HASH_SALT"``,
#: ``env.get("INSPECT_DSN")``): any string literal with one of the repo's prefixes.
_PREFIXES = "E1|E1BANK|INSPECT|DUBAI_PULSE|KAFKA|RABBITMQ|ASSIST|QDRANT|OPENROUTER|OPENAI"
PREFIXED = re.compile(r"\"((?:" + _PREFIXES + r")_[A-Z0-9_]+)\"")
PLACEHOLDER = re.compile(r"\$\{" + NAME)
ENTRY = re.compile(r"^#?\s*([A-Z][A-Z0-9_]*)=(.*)$")


def _files(patterns: Iterable[str]) -> list[Path]:
    return sorted({p for pattern in patterns for p in ROOT.glob(pattern) if p.is_file()})


def names_read_by_code() -> dict[str, set[str]]:
    """Every variable name read anywhere, mapped to the files that read it."""
    found: dict[str, set[str]] = {}

    def add(name: str, path: Path) -> None:
        if name not in NOT_OURS:
            found.setdefault(name, set()).add(str(path.relative_to(ROOT)))

    for path in _files(f"{d}/**/*.py" for d in CODE_DIRS):
        text = path.read_text()
        for pattern in [*DIRECT, PREFIXED]:
            for name in pattern.findall(text):
                add(name, path)
    for path in _files(["tests/**/*.py"]):
        text = path.read_text()
        for pattern in DIRECT:
            for name in pattern.findall(text):
                add(name, path)
    for path in _files(CONFIG_GLOBS):
        for name in PLACEHOLDER.findall(path.read_text()):
            add(name, path)
    return found


def env_example() -> dict[str, str]:
    """Entries of .env.example, set or commented out, with their (example) values."""
    out: dict[str, str] = {}
    for line in ENV_EXAMPLE.read_text().splitlines():
        m = ENTRY.match(line)
        if m:
            out[m.group(1)] = m.group(2)
    return out


def test_scanner_sees_the_known_readers() -> None:
    # Guards the scanner itself: one name from each kind of read.
    found = names_read_by_code()
    assert "E1BANK_DSN" in found  # os.environ.get
    assert "E1_HASH_SALT" in found  # ENV_SALT constant
    assert "INSPECT_REPO_ROOT" in found  # env.get in settings
    assert "E1_DLD_LANDING" in found  # ROOT_ENV constant
    assert "DUBAI_PULSE_CLIENT_ID" in found  # ${...} in a pipeline.yaml
    assert "AIRFLOW_UID" in found  # ${...} in a compose file
    assert "E1_TEST_DSN" in found  # tests


def test_every_variable_read_is_documented() -> None:
    documented = set(env_example())
    missing = {n: sorted(f) for n, f in names_read_by_code().items() if n not in documented}
    assert not missing, f"add these to .env.example: {missing}"


def test_every_documented_variable_is_read() -> None:
    read = set(names_read_by_code())
    unused = sorted(set(env_example()) - read)
    assert not unused, f"nothing reads these .env.example entries: {unused}"


def test_every_entry_has_a_comment() -> None:
    # A comment line directly above each entry, or above a group of related entries (HOST and
    # PORT share one).
    lines = ENV_EXAMPLE.read_text().splitlines()
    for i, line in enumerate(lines):
        if ENTRY.match(line):
            j = i - 1
            while j >= 0 and ENTRY.match(lines[j]):
                j -= 1
            assert j >= 0 and lines[j].startswith("#"), f"no comment above {line!r}"


def test_no_airflow_connections() -> None:
    # Nothing reads Airflow connections; the callables use E1BANK_DSN and the spec URLs.
    assert "AIRFLOW_CONN_" not in ENV_EXAMPLE.read_text()


def _dsn_parts() -> tuple[str, str, str]:
    env = env_example()
    return env["E1BANK_USER"], env["E1BANK_PASSWORD"], env["E1BANK_DB"]


def test_example_dsn_matches_the_compose_credentials() -> None:
    user, password, db = _dsn_parts()
    assert env_example()["E1BANK_DSN"] == f"postgresql://{user}:{password}@localhost:5432/{db}"


def test_compose_fallbacks_match_the_example() -> None:
    # Compose uses these when .env is absent; a different value means a volume created without
    # .env has another password than the tools expect.
    user, password, db = _dsn_parts()
    expected = {"E1BANK_USER": user, "E1BANK_PASSWORD": password, "E1BANK_DB": db}
    fallback = re.compile(r"\$\{(E1BANK_USER|E1BANK_PASSWORD|E1BANK_DB):-([^}]*)\}")
    for path in _files(["docker-compose*.yml"]):
        for name, value in fallback.findall(path.read_text()):
            assert value == expected[name], f"{path.name}: ${{{name}:-{value}}}"


@pytest.mark.parametrize("folder", ["streaming", "Makefile"])
def test_built_in_dsns_match_the_example(folder: str) -> None:
    dsn = env_example()["E1BANK_DSN"]
    target = ROOT / folder
    paths = [target] if target.is_file() else sorted(target.rglob("*.py"))
    # DSNs of the e1bank database (the Inspector demo database is a separate one).
    literal = re.compile(r"postgresql://[^\s\"'@]+@localhost:5432/e1bank(?![A-Za-z0-9_])")
    seen = 0
    for path in paths:
        for value in literal.findall(path.read_text()):
            seen += 1
            assert value == dsn, f"{path.relative_to(ROOT)}: {value} != {dsn}"
    assert seen, f"no built-in DSN found under {folder}"


def test_built_in_rabbitmq_credentials_match_the_example() -> None:
    env = env_example()
    user, password = env["RABBITMQ_USER"], env["RABBITMQ_PASSWORD"]
    assert env["RABBITMQ_AMQP_URL"] == f"amqp://{user}:{password}@localhost:5672/%2F"
    literal = re.compile(r"amqp://[^\s\"']+@localhost:5672/%2F")
    for path in sorted((ROOT / "streaming").rglob("*.py")):
        for value in literal.findall(path.read_text()):
            assert value == env["RABBITMQ_AMQP_URL"], path.relative_to(ROOT)
    stream = yaml.safe_load((ROOT / "docker-compose.stream.yml").read_text())
    rabbit = stream["services"]["rabbitmq"]["environment"]
    assert rabbit["RABBITMQ_DEFAULT_USER"] == f"${{RABBITMQ_USER:-{user}}}"
    assert rabbit["RABBITMQ_DEFAULT_PASS"] == f"${{RABBITMQ_PASSWORD:-{password}}}"


def test_makefile_install_and_inspect_defaults() -> None:
    makefile = (ROOT / "Makefile").read_text()
    # V5: CI and `de-inspect serve` need the api extra.
    assert 'pip install -e ".[dev,api]"' in makefile
    # V3/V4: `make inspect` reads the same database as everything else unless told otherwise.
    assert re.search(r"^INSPECT_DSN \?= \$\(or \$\(E1BANK_DSN\),", makefile, re.M)
