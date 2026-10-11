import sys
from pathlib import Path

# scripts/ is not a package: make eval_golden importable from the tests.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
