"""确保无论 pytest 从哪个目录/导入模式运行，都能 import 到仓库根的 subrouter 包。"""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
