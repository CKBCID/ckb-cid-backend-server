#!/usr/bin/env python3
"""Validate the monitoring bundle offline with Python 3 and promtool."""

import json
from pathlib import Path
import re
import subprocess


ROOT = Path(__file__).resolve().parents[1]
PROMETHEUS = ROOT / "monitoring/prometheus"
DASHBOARD = ROOT / "monitoring/grafana/cid-backend.json"


def promtool(*args, stdin=None):
    subprocess.run(
        ["promtool", *args], cwd=PROMETHEUS, input=stdin, text=True, check=True
    )


def check_dashboard():
    dashboard = json.loads(DASHBOARD.read_text())
    variables = {v["name"]: v for v in dashboard["templating"]["list"]}
    if variables["datasource"]["query"] != "prometheus" or variables["instance"]["multi"]:
        raise ValueError("Expected Prometheus and a single selected instance")
    if not variables["process_type_hash"]["includeAll"]:
        raise ValueError("Process filter must support all workers")

    ids, occupied, queries = set(), set(), []
    for panel in dashboard["panels"]:
        pid = panel["id"]
        if pid in ids:
            raise ValueError(f"Duplicate panel ID {pid}")
        ids.add(pid)
        grid = panel["gridPos"]
        for x in range(grid["x"], grid["x"] + grid["w"]):
            for y in range(grid["y"], grid["y"] + grid["h"]):
                if (x, y) in occupied or not 0 <= x < 24:
                    raise ValueError(f"Invalid grid position for panel {pid}")
                occupied.add((x, y))
        if panel["type"] == "row":
            continue
        if panel["datasource"]["uid"] != "${datasource}" or not panel["targets"]:
            raise ValueError(f"Missing data source or queries on panel {pid}")
        for target in panel["targets"]:
            expr = target["expr"]
            if 'job="cid-backend",instance="$instance"' not in expr:
                raise ValueError(f"Missing instance selector on panel {pid}")
            # Feed the actual PromQL parser both the All and multi-value cases.
            for variant, pattern in [("all", ".+"), ("multi", "(0xabc|0xdef)")]:
                query = expr.replace("$instance", "127.0.0.1:9100")
                query = query.replace("${process_type_hash:regex}", pattern)
                if re.search(r"\$[a-zA-Z_{]", query):
                    raise ValueError(f"Unresolved variable in {query}")
                queries.append({
                    "record": f"panel_{pid}_{target['refId']}_{variant}",
                    "expr": query,
                })
    if not queries:
        raise ValueError("Dashboard has no queries")
    # JSON is valid YAML. These synthetic recording rules never reach the server.
    promtool("check", "rules", "--lint-fatal", stdin=json.dumps({
        "groups": [{"name": "dashboard", "rules": queries}]
    }))


def check_runbook():
    rules = (PROMETHEUS / "cid-backend.rules.yml").read_text()
    guide = (ROOT / "docs/monitoring.md").read_text()
    sections = {
        title.lower().replace(" ", "-"): body
        for title, body in re.findall(r"^### (.+?)\n([\s\S]*?)(?=^##|\Z)", guide, re.M)
    }
    for alert in rules.split("- alert: ")[1:]:
        name = alert.splitlines()[0]
        link = re.search(r"runbook_url: \S+/docs/monitoring.md#([\w-]+)", alert)
        if not link or name not in sections.get(link[1], ""):
            raise ValueError(f"Missing or mismatched runbook section for {name}")


if __name__ == "__main__":
    promtool("check", "config", "--lint-fatal", "prometheus.yml")
    promtool("test", "rules", "cid-backend.rules.test.yml")
    check_dashboard()
    check_runbook()
