"""Owned idle child for launcher acceptance; no services or database access."""
import time
import json
import sys

print(json.dumps({'executable':sys.executable,'prefix':sys.prefix}),flush=True)
time.sleep(60)
