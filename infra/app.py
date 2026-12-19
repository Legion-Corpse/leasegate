"""CDK entry point. Builds the Lambda bundle (Linux arm64 Cedar wheel + our packages), then the stack."""
import shutil
import subprocess
import sys
from importlib.metadata import version
from pathlib import Path

import aws_cdk as cdk

sys.path.insert(0, str(Path(__file__).parent))
from stack import LeaseGateStack  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
PACKAGES = ["leasegate", "mock_mcp", "audit"]


def build_bundle():
    out = ROOT / "build" / "lambda"
    if not (out / "cedarpy").exists():
        out.mkdir(parents=True, exist_ok=True)
        subprocess.run([
            sys.executable, "-m", "pip", "install", "--quiet", "--no-deps", "--only-binary=:all:",
            "--platform", "manylinux2014_aarch64", "--implementation", "cp", "--python-version", "3.12",
            "--target", str(out), f"cedarpy=={version('cedarpy')}",
        ], check=True)
    for pkg in PACKAGES:
        shutil.rmtree(out / pkg, ignore_errors=True)
        shutil.copytree(ROOT / "src" / pkg, out / pkg, ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
    return out


app = cdk.App()
LeaseGateStack(app, "LeaseGate", bundle_dir=str(build_bundle()))
app.synth()
