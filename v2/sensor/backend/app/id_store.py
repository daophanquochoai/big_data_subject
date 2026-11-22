"""Số mã Máy ảo kế tiếp, lưu trên volume để mã không lặp lại qua Tạo lại hay khởi động lại."""
from pathlib import Path

FIRST_ID = 1


class IdStore:
    def __init__(self, path: Path):
        self.path = Path(path)
        self.saved: int | None = None

    def load(self) -> int:
        try:
            self.saved = int(self.path.read_text())
        except FileNotFoundError:
            self.saved = None
            return FIRST_ID
        return self.saved

    def save(self, next_id: int) -> None:
        """Chỉ ghi khi số đổi, vì luồng phát gọi mỗi Nhịp."""
        if next_id == self.saved:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.write_text(str(next_id))
        self.saved = next_id
