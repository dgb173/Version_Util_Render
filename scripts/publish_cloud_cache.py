"""Reproduce fusiones de caché validadas sobre main reciente; nunca hace force push."""
import argparse
import os
from pathlib import Path
import subprocess
import tempfile
import time
from types import SimpleNamespace
from cloud_cache_pipeline import ROOT, merge


def git(*args, cwd, check=True):
    return subprocess.run(['git', *args], cwd=cwd, check=check)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--kind', choices=['upcoming', 'finished', 'list'], required=True)
    args = parser.parse_args()
    if not os.getenv('GITHUB_ACTIONS'):
        raise RuntimeError('El publicador solo se ejecuta en un runner desechable de GitHub')
    repo = os.environ['GITHUB_REPOSITORY']
    subprocess.run(['gh', 'auth', 'setup-git'], check=True)
    for attempt in range(3):
        with tempfile.TemporaryDirectory(prefix='cloud-cache-publish-') as directory:
            target = Path(directory) / 'repo'
            git('clone', '--depth=1', '--filter=blob:none', '--sparse', '--branch', 'main',
                f'https://github.com/{repo}.git', str(target), cwd=ROOT)
            git('sparse-checkout', 'set', 'data', cwd=target)
            merge(SimpleNamespace(root=target, kind=args.kind, prepared=ROOT / 'prepared', results=ROOT / 'results'))
            git('config', 'user.name', 'github-actions[bot]', cwd=target)
            if args.kind == 'finished':
                paths = ['data/cache_control', 'data/explorer_recent.json']
            else:
                paths = ['data.json', 'data/data.json', 'data/data_precacheo.json',
                    'data/data_pending_results.json', 'data/cache_control', 'data/cache_archive']
            git('add', '--', *paths, cwd=target)
            diff = git('diff', '--cached', '--quiet', cwd=target, check=False)
            if diff.returncode == 0:
                print('No hay cambios nuevos que publicar')
                return 0
            if diff.returncode != 1:
                raise RuntimeError('No se pudieron inspeccionar los cambios preparados en Git')
            kind_es = {'upcoming': 'proximos', 'finished': 'terminados', 'list': 'lista'}.get(args.kind, args.kind)
            git('commit', '-m', f'chore: cache validada de {kind_es} ({os.environ.get("GITHUB_RUN_ID")})', cwd=target)
            if git('push', 'origin', 'HEAD:main', cwd=target, check=False).returncode == 0:
                print('Caché publicada correctamente')
                return 0
        time.sleep(2 ** attempt)
    raise RuntimeError('Falló la publicación tras tres intentos limpios')


if __name__ == '__main__':
    raise SystemExit(main())
