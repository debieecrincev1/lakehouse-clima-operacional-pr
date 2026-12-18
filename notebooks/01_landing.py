# Databricks notebook source
from pathlib import Path
import sys

try:
    root = Path(dbutils.widgets.get("projeto_dir"))
except Exception:
    root = Path.cwd().parent
sys.path.insert(0, str(root / "src"))

from clima_pr.pipeline import run_step

run_step(spark, dbutils, root, "landing")
