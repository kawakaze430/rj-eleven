#!/usr/bin/env python3
"""Run pytest and emit a deterministic JSON test report for verify-pr-evidence.mjs."""

from __future__ import annotations

import argparse
import json
import pathlib
import subprocess
import sys
import time
import xml.etree.ElementTree as ET


def main() -> int:
    parser = argparse.ArgumentParser(description="Run pytest and emit a JSON test report.")
    parser.add_argument("--report", required=True, help="Output JSON report path.")
    parser.add_argument("pytest_args", nargs=argparse.REMAINDER, help="Arguments passed to pytest.")
    args = parser.parse_args()

    report_path = pathlib.Path(args.report)
    report_path.parent.mkdir(parents=True, exist_ok=True)
    junit_path = report_path.with_suffix(".junit.xml")

    pytest_args = list(args.pytest_args)
    if pytest_args and pytest_args[0] == "--":
        pytest_args = pytest_args[1:]

    started = time.perf_counter()
    cmd = [sys.executable, "-m", "pytest", "-q", f"--junitxml={junit_path}", *pytest_args]
    proc = subprocess.run(cmd, check=False)
    duration_ms = round((time.perf_counter() - started) * 1000, 2)

    total = 0
    failed = 0
    errors = 0
    skipped = 0
    cases: list[dict[str, object]] = []

    if junit_path.exists():
        tree = ET.parse(junit_path)
        root = tree.getroot()
        suites = root.findall(".//testsuite") if root.tag == "testsuites" else [root]
        for suite in suites:
            for tc in suite.findall("testcase"):
                total += 1
                status = "passed"
                if tc.find("failure") is not None:
                    failed += 1
                    status = "failed"
                elif tc.find("error") is not None:
                    errors += 1
                    status = "error"
                elif tc.find("skipped") is not None:
                    skipped += 1
                    status = "skipped"
                cases.append(
                    {
                        "classname": tc.attrib.get("classname", ""),
                        "name": tc.attrib.get("name", ""),
                        "status": status,
                        "time": float(tc.attrib.get("time", "0") or 0),
                    }
                )
        junit_path.unlink(missing_ok=True)

    passed = total - failed - errors - skipped
    payload = {
        "total": total,
        "passed": passed,
        "failed": failed,
        "errors": errors,
        "skipped": skipped,
        "duration_ms": duration_ms,
        "exit_code": proc.returncode,
        "tests": cases,
    }
    report_path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    print(f"Wrote JSON test report: {report_path} (total={total}, passed={passed}, failed={failed}, skipped={skipped})")
    return proc.returncode


if __name__ == "__main__":
    raise SystemExit(main())
