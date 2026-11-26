#!/usr/bin/env python3
"""Check the seven-day cooldown for Cargo, flake, and CI dependency pins."""

import json
import os
import re
import tomllib
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from pathlib import Path
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
CUTOFF = datetime.now(UTC) - timedelta(days=7)


def cargo_dates(item):
    name, versions = item
    key = name.lower()
    prefix = {1: "1", 2: "2", 3: f"3/{key[0]}"}.get(len(key), f"{key[:2]}/{key[2:4]}")
    with urlopen(f"https://index.crates.io/{prefix}/{key}", timeout=30) as response:
        releases = {row["vers"]: row["pubtime"] for row in map(json.loads, response)}
    return [(f"{name} {v}", datetime.fromisoformat(releases[v])) for v in versions]


def github(repo, endpoint):
    request = Request(f"https://api.github.com/repos/{repo}/{endpoint}")
    if token := os.environ.get("GITHUB_TOKEN"):
        request.add_header("Authorization", f"Bearer {token}")
    with urlopen(request, timeout=30) as response:
        return json.load(response)


def dependency_dates():
    crates = {}
    for package in tomllib.loads((ROOT / "Cargo.lock").read_text())["package"]:
        if "source" in package:
            if package["source"] != "registry+https://github.com/rust-lang/crates.io-index":
                raise ValueError(f"Unknown Cargo source for {package['name']}")
            crates.setdefault(package["name"], []).append(package["version"])
    with ThreadPoolExecutor(max_workers=8) as pool:
        for group in pool.map(cargo_dates, crates.items()):
            yield from group

    nodes = json.loads((ROOT / "flake.lock").read_text())["nodes"]
    for name, node in nodes.items():
        if pin := node.get("locked"):
            yield name, datetime.fromtimestamp(pin["lastModified"], UTC)
            if pin["type"] == "tarball":
                with urlopen(Request(pin["url"], method="HEAD"), timeout=30) as response:
                    yield name, parsedate_to_datetime(response.headers["Last-Modified"])

    actions = set()
    for workflow in (ROOT / ".github/workflows").glob("*.y*ml"):
        for line in workflow.read_text().splitlines():
            if re.match(r"\s*(?:-\s+)?uses:\s*(?!\s*\./)", line):
                match = re.fullmatch(
                    r"\s*(?:-\s+)?uses:\s*([\w.-]+/[\w.-]+)@([a-f0-9]{40})\s+#\s*(v[\w.-]+)\s*",
                    line,
                )
                if not match:
                    raise ValueError(f"Expected a pinned action and release tag in {line.strip()}")
                actions.add(match.groups())
    for repo, sha, tag in sorted(actions):
        release = github(repo, f"releases/tags/{tag}")
        commit = github(repo, f"commits/{tag}")
        if commit["sha"] != sha:
            raise ValueError(f"{repo} {tag} does not match its pinned commit")
        yield f"{repo} {tag}", datetime.fromisoformat(release["published_at"])
        yield f"{repo} {sha}", datetime.fromisoformat(commit["commit"]["committer"]["date"])


if __name__ == "__main__":
    recent = [f"{name} ({date.isoformat()})" for name, date in dependency_dates() if date > CUTOFF]
    if recent:
        raise SystemExit("Dependencies inside the seven-day cooldown:\n" + "\n".join(recent))
    print(f"All dependency pins satisfy the seven-day cooldown (cutoff {CUTOFF.isoformat()}).")
