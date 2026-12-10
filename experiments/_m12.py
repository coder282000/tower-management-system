"""Shared helpers for Milestone 12 (TowerFS and the capstone pipeline)."""
import csv
import os

SERVERS = ["mgr1", "mgr2", "mgr3", "mgr4"]
PARTS = ("dfs_io", "dfs_placement", "dfs_failure", "pipeline")


def load_raw():
    raw = {}
    for p in PARTS:
        path = f"results/week12_{p}.csv"
        if not os.path.exists(path):
            continue
        rows = []
        for r in csv.DictReader(open(path)):
            row = {}
            for k, v in r.items():
                if v == "" or v is None:
                    row[k] = None
                    continue
                try:
                    row[k] = int(v)
                    continue
                except ValueError:
                    pass
                try:
                    row[k] = float(v)
                    continue
                except ValueError:
                    row[k] = v
            rows.append(row)
        raw[p] = rows
    return raw
