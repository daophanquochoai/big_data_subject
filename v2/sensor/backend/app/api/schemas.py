"""Thân request và kiểm tra Cấu hình ở biên HTTP."""
from fastapi import HTTPException
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from engine.config import Config, Method, Subset


class PreviewRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    method: Method
    subset: Subset
    seed: int = Field(0, ge=0)
    noise: float | None = Field(None, ge=0, le=1)  # mặc định: mức nhiễu đang dùng
    warp_range: tuple[float, float] | None = None   # mặc định: khoảng đang dùng


def merge(current: dict, patch: dict) -> dict:
    """PATCH: trường lồng (faults, method_weights) gộp một tầng, trường khác thay nguyên."""
    out = dict(current)
    for k, v in patch.items():
        out[k] = {**out[k], **v} if isinstance(out.get(k), dict) and isinstance(v, dict) else v
    return out


def validated(data: dict) -> Config:
    """Config từ dict, hoặc 422 kèm từng trường sai để FE tô đỏ đúng ô."""
    try:
        return Config.model_validate(data)
    except ValidationError as e:
        raise HTTPException(422, [{"loc": [str(p) for p in err["loc"]], "msg": err["msg"]} for err in e.errors()])
