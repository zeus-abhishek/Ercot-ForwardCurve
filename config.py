import os
import json
import hashlib
from pathlib import Path
from datetime import datetime


# =========================================
# .env loader (no external dependencies)
# =========================================
def load_dotenv(path: str = ".env"):
    try:
        with open(path, "r", encoding="utf-8") as f:
            for raw in f:
                line = raw.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                key, value = line.split("=", 1)
                key = key.strip()
                val = value.strip().strip('"').strip("'")
                if key and key not in os.environ:
                    os.environ[key] = val
    except FileNotFoundError:
        pass


ENV_FILE = os.getenv("ENV_FILE", ".env")
load_dotenv(ENV_FILE)


# =========================================
# Configuration (Environment Variables)
# =========================================
HOST = os.getenv("DATABRICKS_INSTANCE")
TOKEN = os.getenv("DATABRICKS_TOKEN")
JOBID = os.getenv("DATABRICKS_JOB_ID")

COMPONENTS_TASK_KEY = os.getenv("COMPONENTS_TASK_KEY", "components_task")

CRUD_READ_JOB_ID = os.getenv("CRUD_READ_JOB_ID")
CRUD_WRITE_JOB_ID = os.getenv("CRUD_WRITE_JOB_ID")
CRUD_JOB_ID = os.getenv("CRUD_JOB_ID")

UC_CATALOG = os.getenv("UC_CATALOG", "main")
UC_SCHEMA = os.getenv("UC_SCHEMA", "default")
CRUD_READ_TASK_KEY = os.getenv("CRUD_READ_TASK_KEY", "ercot_read")
CRUD_WRITE_TASK_KEY = os.getenv("CRUD_WRITE_TASK_KEY", "ercot_write")
AUDIT_TABLE_FQN = os.getenv("AUDIT_TABLE_FQN", f"{UC_CATALOG}.{UC_SCHEMA}.crud_audit_log")

CRUD_TABLES = [
    s.strip()
    for s in os.getenv(
        "CRUD_TABLES",
        "meter_master,cost_component_mapping,product_definitions,forward_curve_data_v3",
    ).split(",")
    if s.strip()
]

TABLE_CONFIG = {
    "meter_master": {
        "pk": "esi_id",
        "editable_cols": "ALL",
    },
    "cost_component_mapping": {
        "pk": "price_formula",
        "editable_cols": [
            "cost_level",
            "cost_type",
            "load_zone",
            "resource_node",
            "formula_type",
            "is_multiplier",
            "description",
        ],
    },
    "product_definitions": {
        "pk": "product",
        "editable_cols": [
            "From_Month",
            "To_Month",
            "From_Hr",
            "To_Hr",
            "Monday",
            "Tuesday",
            "Wednesday",
            "Thursday",
            "Friday",
            "Saturday",
            "Sunday",
        ],
    },
    "forward_curve_data_v3": {
        "pk": ["Curve", "asOfDate", "startDate", "endDate", "Product"],
        "editable_cols": [
            "price",
        ],
    },
}


# =========================================
# Cache config
# =========================================
CACHE_DIR = Path(os.getenv("CACHE_DIR", ".cache"))
RUNS_DIR = CACHE_DIR / "runs"
INDEX_FILE = CACHE_DIR / "index.json"
RUNS_DIR.mkdir(parents=True, exist_ok=True)


# =========================================
# Shared helpers
# =========================================
def as_bool(v):
    if isinstance(v, bool):
        return v
    if isinstance(v, str):
        return v.lower() == "true"
    return False


def _now_iso():
    return datetime.utcnow().isoformat(timespec="seconds") + "Z"


def _param_key(esi_text, asof, fdate, tdate, compute_delta_flag):
    raw = (
        f"{(esi_text or '').strip()}|{(asof or '').strip()}|"
        f"{(fdate or '').strip()}|{(tdate or '').strip()}|{compute_delta_flag}"
    )
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


def _read_json(path, default=None):
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default if default is not None else {}


def _write_json(path, payload):
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(path, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, indent=2)
        return True
    except Exception:
        return False


def cache_save_run(run_id, batch, components, submitted_params):
    blob = {
        "run_id": run_id,
        "ts": _now_iso(),
        "batch": batch or {},
        "components": components or {},
        "submitted_params": submitted_params or {},
    }
    _write_json(RUNS_DIR / f"{run_id}.json", blob)

    idx = _read_json(INDEX_FILE, default={"runs": [], "by_param": {}})
    label = (submitted_params or {}).get("esi_ids", "")[:60]
    pk = _param_key(
        (submitted_params or {}).get("esi_ids"),
        (submitted_params or {}).get("as_of_date"),
        (submitted_params or {}).get("from_date"),
        (submitted_params or {}).get("to_date"),
        (submitted_params or {}).get("compute_delta"),
    )
    status = (batch or {}).get("status")

    idx["runs"] = [r for r in idx.get("runs", []) if r.get("run_id") != run_id]
    idx["runs"].insert(
        0,
        {
            "run_id": run_id,
            "ts": blob["ts"],
            "label": label,
            "param_key": pk,
            "status": status,
        },
    )
    if pk:
        idx.setdefault("by_param", {})[pk] = run_id
    _write_json(INDEX_FILE, idx)


def cache_list_runs(limit=50):
    idx = _read_json(INDEX_FILE, default={"runs": []})
    return idx.get("runs", [])[:limit]


def cache_get_by_run_id(run_id):
    return _read_json(RUNS_DIR / f"{run_id}.json", default=None)


def cache_get_by_params(esi_text, asof, fdate, tdate, compute_delta_flag):
    pk = _param_key(esi_text, asof, fdate, tdate, compute_delta_flag)
    idx = _read_json(INDEX_FILE, default={"by_param": {}})
    rid = idx.get("by_param", {}).get(pk)
    if not rid:
        return None
    return cache_get_by_run_id(rid)


def _require_env(keys):
    missing = [k for k in keys if not os.getenv(k)]
    if missing:
        raise RuntimeError(f"Missing environment variables: {', '.join(missing)}")


def _ensure_dict(value):
    if isinstance(value, dict):
        return value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
            return parsed if isinstance(parsed, dict) else {}
        except Exception:
            return {}
    return {}


def _fqn(tbl: str) -> str:
    if "." in tbl:
        return tbl
    return f"{UC_CATALOG}.{UC_SCHEMA}.{tbl}"