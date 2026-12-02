#!/usr/bin/env bash
# 一键交付自检：验收脚本 + 全部单元/集成测试。
set -euo pipefail
cd "$(dirname "$0")"

echo "==> [1/2] 端到端验收脚本 python3 verify.py"
python3 verify.py

echo
echo "==> [2/2] 测试套件 python3 -m unittest discover -s tests"
python3 -m unittest discover -s tests -v

echo
echo "全部检查通过。"
