"""
pipeline.py — ETL puro, desacoplado de la capa HTTP.
Recibe bytes del Excel, devuelve lista de dicts lista para JSON.
"""
import io
import numpy as np
import pandas as pd

# ── Columnas que deben existir en el Excel (validación mínima) ────────────
REQUIRED_COLUMNS = {"VIN", "Estado", "Estado\nentrega"}

# ── Columnas que se conservan ─────────────────────────────────────────────
COLUMNS_TO_KEEP = [
    "Cód.\nagencia",
    "VIN",
    "Estado",
    "Estado\nentrega",
    "Fecha\nenvío KDCS\n(entrega cliente)",
    "Fecha\ningreso",
    "Descr.Modelo",
    "Color vehículo",
    "Nombre propietario",
    "Nro.identificación\npropietario",
    "Telefono movil\npropietario",
    "Año orden producción",
]

# ── Renombrado camelCase para NestJS ──────────────────────────────────────
COLUMN_RENAME = {
    "Cód.\nagencia":                        "sede",
    "VIN":                                  "chassis",
    "Estado":                               "status",
    "Fecha\nenvío KDCS\n(entrega cliente)": "deliveryDate",
    "Fecha\ningreso":                       "createdAt",
    "Descr.Modelo":                         "model",
    "Color vehículo":                       "color",
    "Nombre propietario":                   "clientName",
    "Nro.identificación\npropietario":      "clientId",
    "Telefono movil\npropietario":          "clientPhone",
    "Año orden producción":                 "year",
}

# ── Mapeo de agencias ─────────────────────────────────────────────────────
AGENCY_MAP = {
    "MAT":    "SURMOTOR",
    "GRANDA": "GRANDA_CENTENO",
}

# ── Límite de tamaño de archivo (10 MB) ───────────────────────────────────
MAX_FILE_BYTES = 10 * 1024 * 1024


# ─────────────────────────────────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────────────────────────────────

def _remove_quote(text) -> str | None:
    """Elimina el apóstrofe inicial que Excel agrega para forzar texto."""
    if pd.isna(text):
        return text  # conserva NaN para tratamiento posterior
    text = str(text).strip()
    return text[1:] if text.startswith("'") else text


def _fix_phone(phone) -> str | None:
    """
    Normaliza número de teléfono ecuatoriano:
      - Elimina sufijo '.0' (artefacto de celda numérica en Excel)
      - Antepone '0' a números que empiezan con '9'
      - Retorna None para valores vacíos/nulos
    """
    phone = str(phone).strip()
    if phone in ("nan", "None", ""):
        return None
    phone = phone.replace(".0", "")
    return "0" + phone if phone.startswith("9") else phone


# ─────────────────────────────────────────────────────────────────────────
# Pipeline principal
# ─────────────────────────────────────────────────────────────────────────

def run_etl(file_bytes: bytes) -> list[dict]:
    """
    Ejecuta el pipeline ETL completo.

    Args:
        file_bytes: contenido raw del archivo .xlsx subido.

    Returns:
        Lista de dicts con los vehículos activos (sin ENTREGADOS).

    Raises:
        ValueError: si el archivo excede el límite o faltan columnas requeridas.
        Exception:  si el archivo no es un Excel válido.
    """

    # ── Guard: tamaño ─────────────────────────────────────────────────────
    if len(file_bytes) > MAX_FILE_BYTES:
        raise ValueError(
            f"Archivo demasiado grande ({len(file_bytes) / 1024 / 1024:.1f} MB). "
            f"Máximo permitido: {MAX_FILE_BYTES // 1024 // 1024} MB."
        )

    # ── Extract ───────────────────────────────────────────────────────────
    try:
        df = pd.read_excel(io.BytesIO(file_bytes), header=8)
    except Exception as exc:
        raise ValueError(f"No se pudo leer el archivo Excel: {exc}") from exc

    # ── Guard: columnas requeridas ────────────────────────────────────────
    missing = REQUIRED_COLUMNS - set(df.columns)
    if missing:
        raise ValueError(
            f"El Excel no contiene las columnas requeridas: {missing}. "
            "Verifica que el encabezado esté en la fila 9."
        )

    # ── Transform 1: selección de columnas ───────────────────────────────
    existing = [c for c in COLUMNS_TO_KEEP if c in df.columns]
    df = df[existing].copy()

    # ── Transform 2: limpieza VIN ─────────────────────────────────────────
    df["VIN"] = df["VIN"].apply(_remove_quote)

    # ── Transform 3: limpieza cédula ─────────────────────────────────────
    df["Nro.identificación\npropietario"] = (
        df["Nro.identificación\npropietario"]
        .apply(_remove_quote)
        .replace("", np.nan)
    )

    # ── Transform 4: normalización de teléfono ───────────────────────────
    df["Telefono movil\npropietario"] = (
        df["Telefono movil\npropietario"].apply(_fix_phone)
    )

    # ── Transform 5: primera palabra del modelo ──────────────────────────
    df["Descr.Modelo"] = df["Descr.Modelo"].astype(str).str.split().str[0]

    # ── Transform 6: mapeo de agencias ───────────────────────────────────
    df["Cód.\nagencia"] = df["Cód.\nagencia"].replace(AGENCY_MAP)

    # ── Transform 7: mapeo de estados ────────────────────────────────────
    # Prioridad: ENTREGADO > FACTURADO(→POR_ARRIBAR) > DEVUELTO(→CEDIDO) > NO_FACTURADO
    condiciones = [
        df["Estado\nentrega"] == "ENTREGADO",
        df["Estado"] == "FACTURADO",
        df["Estado"] == "DEVUELTO",
    ]
    valores = ["ENTREGADO", "POR_ARRIBAR", "CEDIDO"]
    df["Estado"] = np.select(condiciones, valores, default="NO_FACTURADO")
    df = df.drop(columns=["Estado\nentrega"])

    # ── Transform 8: renombrar columnas ──────────────────────────────────
    df = df.rename(columns=COLUMN_RENAME)

    # ── Transform 9: parsear fechas (NaT para celdas vacías o inválidas) ──
    df["createdAt"]    = pd.to_datetime(df["createdAt"],    errors="coerce")
    df["deliveryDate"] = pd.to_datetime(df["deliveryDate"], errors="coerce")

    # ── Transform 10: parsear año como entero ────────────────────────────
    if "year" in df.columns:
        df["year"] = pd.to_numeric(df["year"], errors="coerce").astype("Int64")
        df["year"] = df["year"].apply(lambda x: int(x) if pd.notna(x) else None)

    # ── Transform 11: limpiar datos de cliente en vehículos sin asignar ──
    # NO_FACTURADO = stock sin propietario → nullear campos de cliente
    sin_cliente = df["status"] == "NO_FACTURADO"
    for field in ("clientName", "clientId", "clientPhone", "deliveryDate"):
        if field in df.columns:
            df.loc[sin_cliente, field] = None

    # ── Load filter: excluir vehículos ya entregados ─────────────────────
    df = df[df["status"] != "ENTREGADO"]

    # ── Coerción final: NaN / NaT → None para JSON válido ────────────────
    df = df.where(pd.notnull(df), None)

    # ── Serialización segura: garantiza tipos Python nativos ─────────────
    # pd.Timestamp  → "YYYY-MM-DD"
    # pd.NaT        → None
    # numpy int64   → int
    # numpy float64 → float  (o None si es nan)
    def _to_python(val):
        if val is None:
            return None
        if val is pd.NaT:
            return None
        if isinstance(val, pd.Timestamp):
            return val.isoformat()              # "2024-03-15T00:00:00"
        if isinstance(val, float) and (val != val):   # nan check
            return None
        if hasattr(val, "item"):                       # numpy scalar
            v = val.item()
            return None if (isinstance(v, float) and v != v) else v
        return val

    records = df.to_dict(orient="records")
    return [{k: _to_python(v) for k, v in row.items()} for row in records]
