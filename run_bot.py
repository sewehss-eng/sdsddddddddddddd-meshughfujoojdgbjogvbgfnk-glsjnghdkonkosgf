import runpy
import sys

sys.argv[1:] = ["run"]
runpy.run_module("mesh_bot", run_name="__main__")