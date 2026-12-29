"""The secret-scan allowlist must remain exact and value-scoped."""
from pathlib import Path
import re
import tomllib


ROOT = Path(__file__).resolve().parents[1]
EXPECTED_EXACT_REGEXES = {
    "^528e871c2a26c4f0f7773b9754e2e1acae20899d$",
    "^hf_abcdefghijklmnopqrstuvwxyz01234567890abcd$",
    "^hf_abcdefghijklmnopqrstuvwxyz0123456789ABCDEF$",
    "^hf_QWERTYUIOPasdfghjklZXCVBNM0123456789xyzAB$",
    "^max_length=400$",
    "^Ed25519PrivateKey$",
    r"^omnivoice\.dubSplit\.v1$",
}


def test_gitleaks_allowlist_contains_only_reviewed_exact_values():
    config = tomllib.loads((ROOT / ".gitleaks.toml").read_text(encoding="utf-8"))
    allowlist = config["allowlist"]

    assert set(allowlist) == {"description", "regexes"}
    assert set(allowlist["regexes"]) == EXPECTED_EXACT_REGEXES
    assert all(
        regex.startswith("^") and regex.endswith("$")
        for regex in allowlist["regexes"]
    )
    assert "rules" not in config


def test_dub_storage_key_allowlist_does_not_hide_similar_credentials():
    config = tomllib.loads((ROOT / ".gitleaks.toml").read_text(encoding="utf-8"))
    regexes = config["allowlist"]["regexes"]
    assert any(re.fullmatch(regex, "omnivoice.dubSplit.v1") for regex in regexes)
    for value in (
        "omnivoiceXdubSplitXv1",
        "omnivoice.dubSplit.v1-secret",
        "secret-omnivoice.dubSplit.v1",
    ):
        assert not any(re.fullmatch(regex, value) for regex in regexes)


_DOCUMENTATION_PLACEHOLDER = (
    "16ac6d40c509ade30bb5f6a5f56a99873ddb14c0:docs/mobile.md:curl-auth-header:206"
)


_RETIRED_TEST_FIXTURE = (
    "ec5688394221f49f869e254c5059080e042b8e79:tests/test_prod_auth_guard.py:generic-api-key:34"
)


def test_gitleaks_ignores_only_the_reviewed_historical_lines():
    import hashlib
    import subprocess

    text = (ROOT / ".gitleaksignore").read_text(encoding="utf-8")
    entries = [line for line in text.splitlines() if line and not line.startswith("#")]
    assert entries == [_DOCUMENTATION_PLACEHOLDER, _RETIRED_TEST_FIXTURE]
    commit, path, _rule, line = entries[0].split(":")
    shown = subprocess.run(
        ["git", "show", f"{commit}:{path}"], cwd=ROOT, capture_output=True, text=True,
    )
    if shown.returncode:
        # A shallow checkout may only contain the commit under test.
        shallow = subprocess.check_output(
            ["git", "rev-parse", "--is-shallow-repository"], cwd=ROOT, text=True,
        ).strip()
        assert shallow == "true", shown.stderr
    else:
        lines = shown.stdout.splitlines()
        command = lines[int(line) - 1:int(line) + 2]
        assert command[0].startswith("curl ")
        assert any("Authorization: Bearer YOUR_TOKEN" in row for row in command)

    commit, path, _rule, line = entries[1].split(":")
    shown = subprocess.run(
        ["git", "show", f"{commit}:{path}"], cwd=ROOT, capture_output=True,
    )
    if shown.returncode:
        assert subprocess.check_output(
            ["git", "rev-parse", "--is-shallow-repository"], cwd=ROOT, text=True,
        ).strip() == "true", shown.stderr
    else:
        # Pin the exact retired synthetic fixture without copying it back into source.
        retired = shown.stdout.splitlines(keepends=True)[int(line) - 1]
        assert hashlib.sha256(retired).hexdigest() == (
            "d22017d95a3e203e6a7a75fb9724049f9b011d0ae12b8a760fad2251a69e7d61"
        )
        assert retired.rstrip() not in (ROOT / path).read_bytes()
