"""Fail closed on missing declarations, unexpected output, or unapproved axioms."""

import json
import re
import sys


THEOREMS = {
    'BoolWhere.wide_bounds',
    'BoolWhere.wide_exact',
    'BoolWhere.arith_correct',
    'BoolWhere.arith_cmp_correct',
    'BoolWhere.signedCmp_correct',
    'BoolWhere.eval_correct',
    'BoolWhere.select_range_correct',
    'BoolWhere.select_partition_correct',
}
ALLOWED = {'propext', 'Quot.sound', 'Classical.choice'}
REPORT = re.compile(
    r"\s*'([\w.]+)' (?:does not depend on any axioms|depends on axioms:\s*\[([^\]]*)\])"
)


def audit(text):
    result = {}
    text = text.strip()
    pos = 0
    while pos < len(text):
        match = REPORT.match(text, pos)
        if not match:
            raise ValueError(f'unrecognized Lean output: {text[pos:pos + 200]!r}')
        name, names = match.groups()
        deps = {n.strip() for n in names.split(',')} if names else set()
        if name in result or name not in THEOREMS or not deps <= ALLOWED:
            raise ValueError(f'unexpected theorem/axioms: {name}: {sorted(deps)}')
        result[name] = sorted(deps)
        pos = match.end()
    if result.keys() != THEOREMS:
        raise ValueError(f'missing declarations: {THEOREMS - result.keys()}')
    return result


if __name__ == '__main__':
    print(json.dumps(audit(sys.stdin.read()), indent=2, sort_keys=True))
