#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
"${QDB_CICD_AGENT_PYTHON3:-${PYTHON:-python3}}" "${script_dir}/prepare-test-config.py"
