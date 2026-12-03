"""Bronze Parquet listing and HTTP Range-serving API for client-side queries."""

from pathlib import Path

from fastapi import APIRouter, HTTPException
from fastapi.responses import FileResponse

from marketstream.storage.bronze import BronzeParquetReader


def _resolve_safe_parquet_path(base_dir: Path, relative_path: str) -> Path:
    """Resolve a requested relative path strictly inside base_dir."""
    root = base_dir.resolve()
    candidate = (root / relative_path).resolve()
    if candidate == root or root not in candidate.parents:
        raise HTTPException(status_code=400, detail="Invalid file path")
    if candidate.suffix != ".parquet":
        raise HTTPException(status_code=400, detail="Only .parquet files are served")
    if not candidate.is_file():
        raise HTTPException(status_code=404, detail="Parquet file not found")
    return candidate


def create_parquet_router(bronze_dir: Path) -> APIRouter:
    """Create FastAPI router for listing and range-serving Bronze Parquet files."""
    router = APIRouter()
    base_path = Path(bronze_dir)
    reader = BronzeParquetReader(base_path)

    @router.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @router.get("/parquet/files")
    def list_parquet_files() -> dict[str, list[dict[str, int | str]]]:
        files = []
        root = base_path.resolve()
        for fpath in reader.list_files():
            rel = fpath.resolve().relative_to(root).as_posix()
            files.append({"path": rel, "size_bytes": fpath.stat().st_size})
        return {"files": files}

    @router.get("/parquet/files/{relative_path:path}")
    def get_parquet_file(relative_path: str) -> FileResponse:
        resolved = _resolve_safe_parquet_path(base_path, relative_path)
        return FileResponse(
            path=resolved,
            media_type="application/vnd.apache.parquet",
            filename=resolved.name,
        )

    return router
