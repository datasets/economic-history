#!/usr/bin/env python3
"""Compatibility entry point. Rebuild the frozen snapshot with Node.js 22+."""
from pathlib import Path
import subprocess
subprocess.run(["node", str(Path(__file__).with_name("build.ts"))], check=True)
