#!/usr/bin/env python3
"""仓库根目录验收入口：运行端到端场景自检（含删除重叠条件回归）。

用法：``python3 verify.py``
退出码 0 表示全部验收检查通过。
"""

import sys
from pathlib import Path

# 允许从任意 cwd / 隔离模式（python -I）直接运行本脚本
sys.path.insert(0, str(Path(__file__).resolve().parent))

from subrouter.demo import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())
