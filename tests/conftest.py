"""测试公共配置:所有测试禁用启动自检(避免 import 时访问网络)。"""

import os

os.environ.setdefault("SELF_CHECK", "false")
