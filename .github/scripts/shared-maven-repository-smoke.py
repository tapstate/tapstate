"""Exercise remote provenance, immutable snapshots, corruption and conflicts."""
import importlib.util
from pathlib import Path
import tempfile

from maven_repository_sources import public_origins

spec = importlib.util.spec_from_file_location('repository', Path(__file__).with_name('shared-maven-repository.py'))
repository = importlib.util.module_from_spec(spec)
spec.loader.exec_module(repository)

with tempfile.TemporaryDirectory() as temporary:
    root = Path(temporary)
    source = root / 'source'
    directory = source / 'example/artifact/1-SNAPSHOT'
    directory.mkdir(parents=True)
    names = ['artifact-1-20260101.000000-1.jar', 'artifact-1-SNAPSHOT.jar', 'artifact-local.jar',
             'private.jar', 'artifact-1-20260102.000000-2.jar']
    approved = next(key for key in public_origins() if key.startswith('nexus-snapshots-'))
    for name in names:
        (directory / name).write_text(name)
    (directory / '_remote.repositories').write_text(
        f'{names[0]}>{approved}=\n{names[1]}>{approved}=\n{names[2]}>=\n{names[3]}>private=\n'
        f'{names[4]}>nexus-snapshots-{"0" * 40}=\n')
    store = root / 'store'
    repository.collect(source, store / 'repository')
    files = repository.inventory(store / 'repository')
    assert len(files) == 2 and not any('SNAPSHOT.jar' in name or 'private.jar' in name or 'local.jar' in name for name in files)
    import json
    (store / 'manifest.json').write_text(json.dumps({'schema': 1, 'files': files}))
    repository.verify(store)
    (directory / names[0]).write_text('changed')
    try:
        repository.collect(source, store / 'repository')
    except ValueError as error:
        assert 'Conflicting' in str(error)
    else:
        raise AssertionError('Conflicting remote bytes accepted')
    (store / 'repository' / 'extra.jar').write_text('unexpected')
    try:
        repository.verify(store)
    except ValueError:
        pass
    else:
        raise AssertionError('Unexpected files accepted')
print('Shared Maven repository checks passed')
