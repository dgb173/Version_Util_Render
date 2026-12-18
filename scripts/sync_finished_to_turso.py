#!/usr/bin/env python
"""Sincroniza los artefactos validados de terminados con la base de datos del Explorador."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "scripts"))


def collect_rows(results_dir: Path) -> list[dict]:
    from cloud_cache_pipeline import mid, quality_error
    from modules.thai_guard import match_has_thai_any

    paths = sorted(Path(results_dir).rglob("result_*.json"))
    if not paths:
        raise RuntimeError("No se encontraron artefactos de resultados de terminados")

    manifest_path = ROOT / "prepared" / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8")) if manifest_path.exists() else None
    if manifest and manifest.get("kind") == "finished":
        expected_shards = set(range(int(manifest["shards"])))
        found_shards = {int(path.stem.split("_")[-1]) for path in paths}
        if found_shards != expected_shards or len(paths) != len(expected_shards):
            raise RuntimeError("Artefactos de terminados incompletos o duplicados")

    rows: list[dict] = []
    seen: set[str] = set()
    for path in paths:
        payload = json.loads(path.read_text(encoding="utf-8"))
        if payload.get("kind") != "finished":
            raise ValueError(f"Tipo de caché inesperado en {path}")
        if manifest:
            shard = int(payload.get("shard", -1))
            expected = {
                mid(row) for row in json.loads(
                    (ROOT / "prepared" / f"jobs_{shard}.json").read_text(encoding="utf-8")
                )
            }
            actual = [mid(row) for row in payload.get("rows") or []]
            actual += [mid(item["source"]) for item in payload.get("failures") or []]
            if shard not in expected_shards or set(actual) != expected or len(actual) != len(expected):
                raise RuntimeError(f"Artefacto de terminados incompleto: {path}")
        for row in payload.get("rows") or []:
            match_id = mid(row)
            if match_has_thai_any(row):
                raise ValueError(f"Resultado terminado con texto en tailandés {match_id}")
            error = quality_error(row, "finished")
            if error:
                raise ValueError(f"Resultado terminado inválido {match_id}: {error}")
            if match_id in seen:
                raise ValueError(f"Resultado terminado duplicado {match_id}")
            seen.add(match_id)
            rows.append(row)
    return rows


def sync_rows(rows: list[dict]) -> int:
    if not os.getenv("LIBSQL_URL", "").strip():
        raise RuntimeError("LIBSQL_URL no está configurada; los artefactos siguen disponibles para importar en local")
    if not os.getenv("LIBSQL_AUTH_TOKEN", "").strip():
        raise RuntimeError("LIBSQL_AUTH_TOKEN no está configurado; los artefactos siguen disponibles para importar en local")

    try:
        # GitHub Actions writes directly to Turso. It never downloads a local
        # replica or imports the large legacy JSON buckets.
        os.environ.setdefault("LIBSQL_REMOTE_ONLY", "1")
        os.environ.setdefault("SQL_BOOTSTRAP_MODE", "schema_only")
        os.environ.setdefault("DATA_LEGACY_SYNC", "0")

        from modules import data_manager, sql_store

        # Turso Free can reject one very large remote transaction. Each result
        # contains several JSON views, so keep both the row count and source
        # payload size bounded before opening a transaction.
        max_rows = 10
        max_source_bytes = 1_000_000
        batch = []
        batch_bytes = 0
        synced = 0
        for row in rows:
            source_bytes = len(json.dumps(row, ensure_ascii=False).encode("utf-8"))
            if batch and (len(batch) >= max_rows or batch_bytes + source_bytes > max_source_bytes):
                sql_store.upsert_matches(batch)
                synced += len(batch)
                print(f"Sincronizados {synced}/{len(rows)} terminados", flush=True)
                batch = []
                batch_bytes = 0
            batch.append((
                row,
                data_manager.get_bucket_name((row.get("main_match_odds") or {}).get("ah_linea")),
                "historical",
            ))
            batch_bytes += source_bytes
        if batch:
            sql_store.upsert_matches(batch)
            synced += len(batch)
        return synced
    except Exception as exc:
        raise RuntimeError(f"No se pudieron sincronizar los terminados con Turso: {exc}") from exc


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results", type=Path, default=Path("results"))
    args = parser.parse_args()

    rows = collect_rows(args.results)
    if not rows:
        print("No hay partidos terminados nuevos para sincronizar")
        return 0

    try:
        synced = sync_rows(rows)
    except Exception as exc:
        detail = str(exc)
        for secret_name in ("LIBSQL_URL", "LIBSQL_AUTH_TOKEN"):
            secret = os.getenv(secret_name, "").strip()
            if secret:
                detail = detail.replace(secret, "[redactado]")
        summary = os.getenv("GITHUB_STEP_SUMMARY")
        if summary:
            with open(summary, "a", encoding="utf-8") as handle:
                handle.write(f"\n### Error al sincronizar terminados con Turso\n\n{detail}\n")
        raise
    print(f"Sincronizados {synced} partidos terminados con Turso")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
