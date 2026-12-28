"""Run promtool on the shipped PrometheusRule spec and Grafana targets, not a second ruleset."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import textwrap

root = Path(__file__).resolve().parents[1]
deploy = root / "deploy/kubernetes"
tool = sys.argv[1] if len(sys.argv) > 1 else "promtool"
with tempfile.TemporaryDirectory() as work:
    path = Path(work)
    spec = (deploy / "prometheus-rules.yaml").read_text().split("\nspec:\n", 1)[1]
    (path / "rules.yml").write_text(textwrap.dedent(spec), encoding="utf-8")
    (path / "tests.yml").write_bytes((root / "scripts/monitoring.test.yml").read_bytes())
    dashboard = json.loads((deploy / "dashboards/cascade.json").read_text())
    queries = [target["expr"] for panel in dashboard["panels"] for target in panel["targets"]]
    records = [{"record": f"dashboard_query_{n}", "expr": expr} for n, expr in enumerate(queries)]
    (path / "dashboard.yml").write_text(json.dumps({"groups": [{"name": "dashboard", "rules": records}]}))
    subprocess.run([tool, "check", "rules", "rules.yml", "dashboard.yml"], cwd=path, check=True)
    subprocess.run([tool, "test", "rules", "tests.yml"], cwd=path, check=True)
