"""Xem trước: sinh thử một Máy ảo bằng nguồn ngẫu nhiên riêng, không đụng Đội máy đang chạy."""
import numpy as np

from engine.config import Config
from engine.data import COLUMNS, Dataset, add_noise
from engine.generators import generate


def preview(dataset: Dataset, cfg: Config, method: str, seed: int, noise: float) -> dict:
    """Vòng đời sinh thử đã cộng nhiễu, kèm vòng đời các Máy nguồn của nó."""
    rng = np.random.default_rng(seed)
    life = generate(method, dataset, rng, cfg)
    data = life.data.copy()
    add_noise(data, dataset.sigma_rows(data), noise, rng)
    return {"method": life.method, "base": life.base, "params": life.params, "columns": COLUMNS,
            "generated": data.tolist(), "sources": {b: dataset.sources[b].tolist() for b in life.base}}
