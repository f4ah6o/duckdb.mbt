import pathlib

def patch(path, pairs):
    p = pathlib.Path(path)
    s = p.read_text()
    for old, new in pairs:
        if old not in s:
            raise SystemExit('missing in ' + path + ': ' + old[:50])
        s = s.replace(old, new)
    p.write_text(s)

patch('src/differential/observation.mbt', [
    ('    type_names: output.types.map(fn(t) { t.sql_name() }),',
     '    type_names: output.types.map(fn(t) { t.sql_name() }),\n    setup_outcomes: [],'),
    ('      { names: [], types: [], type_names: [], rows: [], error: Some(error.category()), }',
     '      {\n        names: [],\n        types: [],\n        type_names: [],\n        setup_outcomes: [],\n        rows: [],\n        error: Some(error.category()),\n      }'),
])

patch('src/differential/corpus_run.mbt', [
    ('      type_names: expected.types,',
     '      type_names: expected.types,\n      setup_outcomes: expected.setup_outcomes,'),
])

patch('src/differential/comparator_wbtest.mbt', [
    ('type_names: [], rows, error: None, }',
     'type_names: [], setup_outcomes: [], rows, error: None, }'),
])
print('sites patched')
