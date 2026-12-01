import json, pathlib, re

p = pathlib.Path('scripts/generate_differential_snapshots.py')
s = p.read_text()

old_emit = 'cells = ", ".join(moonbit_scalar(value) for value in row.values())'
new_emit = (
    'cells = ", ".join('
    'moonbit_scalar(value, columns[i]["type"] if i < len(columns) else "")'
    ' for i, value in enumerate(row.values())'
    ')'
)
if old_emit not in s:
    raise SystemExit('emit line not found')
s = s.replace(old_emit, new_emit)

old_sig = 'def moonbit_scalar(value):'
new_sig = 'def moonbit_scalar(value, sql_type=""):'
if old_sig not in s:
    raise SystemExit('signature not found')
s = s.replace(old_sig, new_sig)

p.write_text(s)
print('generator patched')
