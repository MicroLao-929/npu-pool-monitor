"""NPU generation/model helpers."""
MODEL = "Ascend950DT"
ARCH_MODELS = {"A5": "Ascend950DT", "A3": "Ascend910"}
DEFAULT_ARCH = "A5"
DEFAULT_ARCH_PROFILES = {
    "A5": {"model": "Ascend950DT", "workdir": "", "npu_slots": 8},
    "A3": {"model": "Ascend910", "workdir": "", "npu_slots": 8, "chips_per_npu": 2},
}


def model_arch(model):
    if not isinstance(model, str):
        return None
    if model.startswith("Ascend950"):
        return "A5"
    if model.startswith("Ascend910"):
        return "A3"
    return None


def row_arch(row):
    cards = (row or {}).get("cards") or {}
    models = {c.get("model") for c in cards.values() if isinstance(c, dict) and c.get("model")}
    if len(models) == 1:
        return model_arch(next(iter(models)))
    return None
