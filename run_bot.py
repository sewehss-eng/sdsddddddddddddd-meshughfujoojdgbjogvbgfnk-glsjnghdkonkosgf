import os
import runpy
import sys
from pathlib import Path

if __name__ == "__main__":
    os.chdir(Path(__file__).resolve().parent)
    sys.argv[1:] = ["run", "--login-if-missing"]
    runpy.run_module("mesh_bot", run_name="__main__")
