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
        regex.startswith("^") and regex.endswith("$") for regex in allowlist["regexes"]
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


_RETIRED_TEST_FIXTURE = "ec5688394221f49f869e254c5059080e042b8e79:tests/test_prod_auth_guard.py:generic-api-key:34"


# Each feature retired the same synthetic test key in a separate historical
# commit. Require exactly the fingerprints for the features in this checkout.
_RETIRED_STUDIO_FIXTURES = (
    "3b2f7fcfe3b790c60b3facc68b301818a2e45480:tests/test_prod_f01_tts.py:generic-api-key:27",
    "ff4ac2699d610d5fb0ccddec27b9eddd75c583c7:tests/test_prod_f02_voice_cloning.py:generic-api-key:27",
    "4dfbf30a9393718ae98302d6b5b3441d69339cf3:tests/test_prod_f03_prosody.py:generic-api-key:27",
    "773ac5977282c1174656c1785b0566d9b96326da:tests/test_prod_f04_lip_sync.py:generic-api-key:27",
    "689e3c5f05eb15932b0d908a9f40c837c2d587a7:tests/test_prod_f53_broadcast_mastering.py:generic-api-key:27",
    "efcb5f2c3931482862df9c2d25989ba8e1e7f144:tests/test_prod_f05_streaming.py:generic-api-key:27",
)
_STUDIO_FIXTURE_SHA256 = (
    "693da03274120c1444a408fc6bbbbc54131f4c92c71e20fca46ba18618193dbd"
)


def _check_retired_fixture(fingerprint: str, digest: str) -> None:
    import hashlib
    import subprocess

    commit, path, _rule, line = fingerprint.split(":")
    current = (ROOT / path).read_bytes()
    assert all(
        hashlib.sha256(row).hexdigest() != digest
        for row in current.splitlines(keepends=True)
    )
    shown = subprocess.run(
        ["git", "show", f"{commit}:{path}"],
        cwd=ROOT,
        capture_output=True,
    )
    if shown.returncode:
        assert (
            subprocess.check_output(
                ["git", "rev-parse", "--is-shallow-repository"],
                cwd=ROOT,
                text=True,
            ).strip()
            == "true"
        ), shown.stderr
    else:
        retired = shown.stdout.splitlines(keepends=True)[int(line) - 1]
        assert hashlib.sha256(retired).hexdigest() == digest
        assert retired.rstrip() not in current


def test_gitleaks_ignores_only_the_reviewed_historical_lines():
    import subprocess

    text = (ROOT / ".gitleaksignore").read_text(encoding="utf-8")
    entries = [line for line in text.splitlines() if line and not line.startswith("#")]
    assert entries[:2] == [_DOCUMENTATION_PLACEHOLDER, _RETIRED_TEST_FIXTURE]
    expected = [
        fp for fp in _RETIRED_STUDIO_FIXTURES if (ROOT / fp.split(":")[1]).is_file()
    ]
    assert sorted(entries[2:]) == sorted(expected)
    commit, path, _rule, line = entries[0].split(":")
    shown = subprocess.run(
        ["git", "show", f"{commit}:{path}"],
        cwd=ROOT,
        capture_output=True,
        text=True,
    )
    if shown.returncode:
        # A shallow checkout may only contain the commit under test.
        shallow = subprocess.check_output(
            ["git", "rev-parse", "--is-shallow-repository"],
            cwd=ROOT,
            text=True,
        ).strip()
        assert shallow == "true", shown.stderr
    else:
        lines = shown.stdout.splitlines()
        command = lines[int(line) - 1 : int(line) + 2]
        assert command[0].startswith("curl ")
        assert any("Authorization: Bearer YOUR_TOKEN" in row for row in command)

    _check_retired_fixture(
        entries[1], "d22017d95a3e203e6a7a75fb9724049f9b011d0ae12b8a760fad2251a69e7d61"
    )
    for fingerprint in entries[2:]:
        _check_retired_fixture(fingerprint, _STUDIO_FIXTURE_SHA256)
