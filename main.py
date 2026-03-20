"""
main.py — FastAPI app: expone el endpoint /procesar-excel.
La lógica ETL vive en pipeline.py para ser testeable de forma independiente.
"""
from fastapi import FastAPI, HTTPException, UploadFile, File
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from pipeline import run_etl

# ── Modelos de respuesta para Swagger ────────────────────────────────────

class VehicleRecord(BaseModel):
    sede: str | None = None
    chassis: str | None = None
    status: str | None = None
    deliveryDate: str | None = None
    createdAt: str | None = None
    year: int | None = None
    model: str | None = None
    color: str | None = None
    clientName: str | None = None
    clientId: str | None = None
    clientPhone: str | None = None

class ETLResponse(BaseModel):
    total: int
    data: list[VehicleRecord]

class ErrorResponse(BaseModel):
    detail: str

# ── Tags para agrupar rutas en Swagger ───────────────────────────────────
tags_metadata = [
    {
        "name": "ETL",
        "description": (
            "Pipeline de procesamiento del reporte Excel KDCS. "
            "Transforma el archivo en inventario activo de vehículos."
        ),
    },
    {
        "name": "Sistema",
        "description": "Health-check y estado del servicio.",
    },
]

app = FastAPI(
    title="KIA Dealer ETL",
    description="""
## KIA Dealer ETL Service

Microservicio que procesa el reporte Excel **KDCS** y entrega el inventario
activo de vehículos a NestJS en formato JSON.

### Flujo ETL

1. **Extract** — Lee el `.xlsx` desde la fila 9 (header=8)
2. **Transform** — Limpia VIN, cédula, teléfono; mapea agencias y estados
3. **Load** — Filtra ENTREGADOS y retorna el inventario activo

### Estados de vehículo

| Estado | Descripción |
|---|---|
| `POR_ARRIBAR` | Facturado con cliente asignado, aún no entregado |
| `CEDIDO` | Devuelto / cedido |
| `NO_FACTURADO` | En stock sin propietario asignado |
| ~~`ENTREGADO`~~ | Filtrado — no aparece en la respuesta |

### Sedes

`SURMOTOR` · `SHYRIS` · `GRANDA_CENTENO`
    """,
    version="1.0.0",
    openapi_tags=tags_metadata,
    docs_url="/docs",
    redoc_url="/redoc",
)


@app.get(
    "/health",
    tags=["Sistema"],
    summary="Estado del servicio",
    response_description="Servicio en línea",
)
def health():
    """Verifica que el servicio esté corriendo correctamente."""
    return {"status": "ok"}


@app.post(
    "/procesar-excel",
    tags=["ETL"],
    summary="Procesar reporte Excel KDCS",
    response_description="Inventario activo de vehículos (sin ENTREGADOS)",
    response_model=ETLResponse,
    responses={
        200: {
            "description": "Procesamiento exitoso",
            "content": {
                "application/json": {
                    "example": {
                        "total": 2,
                        "data": [
                            {
                                "sede": "SURMOTOR",
                                "chassis": "3KPA24AD7PE123456",
                                "status": "POR_ARRIBAR",
                                "deliveryDate": "2024-03-15T00:00:00",
                                "createdAt": "2024-01-10T00:00:00",
                                "year": 2025,
                                "model": "SPORTAGE",
                                "color": "BLANCO POLAR",
                                "clientName": "Juan Pérez",
                                "clientId": "1712345678",
                                "clientPhone": "0999123456",
                            },
                            {
                                "sede": "SHYRIS",
                                "chassis": "3KPA12BC8PE654321",
                                "status": "NO_FACTURADO",
                                "deliveryDate": None,
                                "createdAt": "2024-02-05T00:00:00",
                                "year": 2024,
                                "model": "SELTOS",
                                "color": "NEGRO AURORA",
                                "clientName": None,
                                "clientId": None,
                                "clientPhone": None,
                            },
                        ],
                    }
                }
            },
        },
        422: {
            "description": "Archivo inválido o columnas faltantes",
            "model": ErrorResponse,
            "content": {
                "application/json": {
                    "examples": {
                        "tipo_incorrecto": {
                            "summary": "No es un Excel",
                            "value": {"detail": "Solo se aceptan archivos Excel (.xlsx o .xls)."},
                        },
                        "columnas_faltantes": {
                            "summary": "Columnas requeridas ausentes",
                            "value": {
                                "detail": "El Excel no contiene las columnas requeridas: {'VIN'}. "
                                          "Verifica que el encabezado esté en la fila 9."
                            },
                        },
                        "archivo_muy_grande": {
                            "summary": "Archivo supera el límite",
                            "value": {"detail": "Archivo demasiado grande (12.3 MB). Máximo permitido: 10 MB."},
                        },
                    }
                }
            },
        },
        500: {
            "description": "Error interno del servidor",
            "model": ErrorResponse,
        },
    },
)
async def procesar_excel(
    file: UploadFile = File(
        ...,
        description="Archivo Excel KDCS (.xlsx o .xls). Máximo **10 MB**. "
                    "El encabezado debe estar en la **fila 9** del reporte.",
    ),
):
    """
    Ejecuta el pipeline ETL sobre el reporte mensual KDCS:

    1. **Extrae** las filas de vehículos desde la fila 10 del Excel.
    2. **Transforma**:
       - Limpia VIN y cédula (elimina apóstrofe inicial de Excel).
       - Normaliza teléfono (elimina `.0` flotante, antepone `0` a números que inician con `9`).
       - Toma solo la primera palabra del modelo (`SPORTAGE 1.6T` → `SPORTAGE`).
       - Mapea códigos de agencia (`MAT` → `SURMOTOR`, `GRANDA` → `GRANDA_CENTENO`).
       - Determina el estado final con prioridad: `ENTREGADO` > `POR_ARRIBAR` > `CEDIDO` > `NO_FACTURADO`.
       - Limpia datos de cliente en vehículos `NO_FACTURADO`.
    3. **Filtra** los vehículos `ENTREGADO` (ya no son inventario activo).
    4. **Retorna** `{ total, data[] }` listo para el backend NestJS.
    """
    # ── Validación de extensión ───────────────────────────────────────────
    if not file.filename or not file.filename.lower().endswith((".xlsx", ".xls")):
        raise HTTPException(
            status_code=422,
            detail="Solo se aceptan archivos Excel (.xlsx o .xls).",
        )

    contents = await file.read()

    try:
        records = run_etl(contents)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(
            status_code=500,
            detail=f"Error interno al procesar el Excel: {exc}",
        ) from exc

    return JSONResponse(content={"total": len(records), "data": records})
