"""Load the hyphenated plugin directory under its market import name."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[3]
PLUGIN_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))
plugins = importlib.import_module("plugins")

spec = importlib.util.spec_from_file_location(
    "plugins.dsh_adapter",
    PLUGIN_ROOT / "__init__.py",
    submodule_search_locations=[str(PLUGIN_ROOT)],
)
if spec is None or spec.loader is None:
    raise RuntimeError(f"无法加载 DSH Adapter 测试包: {PLUGIN_ROOT}")
package = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = package
spec.loader.exec_module(package)
plugins.dsh_adapter = package
