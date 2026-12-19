# coding=utf-8
# Copyright 2024 XiaHan
#
# Use of this source code is governed by an MIT-style
# license that can be found in the LICENSE file or at
# https://opensource.org/licenses/MIT.

"""Settings API for the BT subsystem: GET/POST /api/settings/bt.

No auth by design (protected reverse proxy assumed); ``bt-settings-writable:
false`` turns the endpoint read-only (403). Env-locked fields are rejected with
400 naming the env var instead of silently overwriting the stored value.
"""

from typing import Any, Dict, Optional

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from olah.bt.settings import VALID_SEED_RATIOS

router = APIRouter()


def _bt_manager(request: Request):
    return getattr(request.app.state, "bt_manager", None)


def _no_manager_payload(config) -> Dict[str, Any]:
    return {
        "stored": {"use_bt": False, "seed_ratio": 0},
        "effective": {"use_bt": False, "seed_ratio": 0},
        "env_overrides": {},
        "available": False,
        "unavailable_reason": "unconfigured",
        "writable": bool(getattr(config, "bt_settings_writable", True)),
        "valid_seed_ratios": list(VALID_SEED_RATIOS),
        "status": {
            "torrents_active": 0,
            "uploaded_bytes": 0,
            "downloaded_bytes": 0,
            "bt_data_bytes": 0,
            "jobs": [],
        },
    }


@router.get("/api/settings/bt")
async def get_bt_settings(request: Request):
    manager = _bt_manager(request)
    if manager is None:
        return JSONResponse(_no_manager_payload(request.app.state.app_settings.config))
    return JSONResponse(manager.api_status())


@router.post("/api/settings/bt")
async def post_bt_settings(request: Request):
    config = request.app.state.app_settings.config
    if not getattr(config, "bt_settings_writable", True):
        return JSONResponse({"error": "BT settings are read-only (bt-settings-writable=false)."}, status_code=403)
    manager = _bt_manager(request)
    if manager is None:
        return JSONResponse({"error": "BT subsystem is not configured."}, status_code=400)
    try:
        payload = await request.json()
    except Exception:
        return JSONResponse({"error": "Body must be JSON."}, status_code=400)
    if not isinstance(payload, dict) or not payload:
        return JSONResponse({"error": "Body must be a non-empty JSON object."}, status_code=400)

    overrides = manager.settings.env_overrides()
    use_bt: Optional[bool] = None
    seed_ratio: Optional[int] = None

    if "use_bt" in payload:
        value = payload["use_bt"]
        if not isinstance(value, bool):
            return JSONResponse({"error": "use_bt must be a boolean."}, status_code=400)
        if overrides.get("USE_BT"):
            return JSONResponse(
                {"error": "use_bt is locked by the USE_BT environment variable."},
                status_code=400,
            )
        use_bt = value
    if "seed_ratio" in payload:
        value = payload["seed_ratio"]
        if not isinstance(value, int) or isinstance(value, bool) or value not in VALID_SEED_RATIOS:
            return JSONResponse(
                {"error": f"seed_ratio must be one of {VALID_SEED_RATIOS}."}, status_code=400
            )
        if overrides.get("BT_SEED_RATIO"):
            return JSONResponse(
                {"error": "seed_ratio is locked by the BT_SEED_RATIO environment variable."},
                status_code=400,
            )
        seed_ratio = value
    for key in payload:
        if key not in ("use_bt", "seed_ratio"):
            return JSONResponse({"error": f"Unknown field: {key}"}, status_code=400)

    if use_bt is None and seed_ratio is None:
        # Nothing to apply (e.g. an ignored seed_ratio): report current state.
        return JSONResponse(manager.api_status())

    try:
        result = await manager.apply_settings(use_bt=use_bt, seed_ratio=seed_ratio)
    except ValueError as e:
        return JSONResponse({"error": str(e)}, status_code=400)
    return JSONResponse(result)
