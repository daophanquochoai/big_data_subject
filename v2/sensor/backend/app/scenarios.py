"""Kịch bản: Cấu hình lưu thành file JSON có tên trong thư mục trạng thái."""
import json
import re
from pathlib import Path

NAME = re.compile(r"[A-Za-z0-9_-]{1,64}")  # chặn đường dẫn lạ trong tên file


class InvalidName(ValueError):
    pass


class ScenarioStore:
    """Tên lạ ném InvalidName; Kịch bản không có ném FileNotFoundError."""

    def __init__(self, directory: Path):
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)

    def _path(self, name: str) -> Path:
        if not NAME.fullmatch(name):
            raise InvalidName(name)
        return self.directory / f"{name}.json"

    def names(self) -> list[str]:
        return sorted(p.stem for p in self.directory.glob("*.json"))

    def load(self, name: str) -> dict:
        return json.loads(self._path(name).read_text(encoding="utf-8"))

    def save(self, name: str, config: dict) -> None:
        self._path(name).write_text(json.dumps(config, indent=1), encoding="utf-8")

    def delete(self, name: str) -> None:
        self._path(name).unlink()
