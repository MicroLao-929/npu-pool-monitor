"""Render the NPU selector's observations as an offline, auto-reloading dashboard."""
import json
from pathlib import Path
def render(report):
    template=(Path(__file__).resolve().parent / 'web' / 'dashboard.html').read_text(encoding='utf8')
    data=json.dumps(report,separators=(',',':'),ensure_ascii=False).replace('<','\\u003c')
    return template.replace('/*POOL_DATA*/',data)
