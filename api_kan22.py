"""Route de prévision fondée sur les mesures fournies dans la requête."""
from typing import Annotated, Literal
from fastapi import APIRouter, FastAPI, HTTPException
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field
from kan22 import Indisponible, service

Concentration = Annotated[float, Field(ge=0, allow_inf_nan=False, strict=True)]


class Mesure(BaseModel):
    model_config = ConfigDict(extra="forbid")
    timestamp: AwareDatetime
    pm2_5: Concentration
    pm10: Concentration


class Demande(BaseModel):
    model_config = ConfigDict(extra="forbid")
    sensor_id: Literal["CAP_001", "CAP_002", "CAP_003"]
    instant: AwareDatetime
    mesures: list[Mesure] = Field(min_length=2, max_length=10000)


routeur = APIRouter()


@routeur.post("/predictions/h1")
def prevision(demande: Demande):
    dates = [m.timestamp for m in demande.mesures]
    if len(set(dates)) != len(dates):
        raise HTTPException(422, "Horodatage dupliqué")
    lignes = [(demande.sensor_id, m.timestamp, m.pm2_5, m.pm10) for m in demande.mesures]
    try:
        return service().prevoir(lignes, demande.sensor_id, demande.instant)
    except ValueError as erreur:
        raise HTTPException(422, str(erreur)) from erreur
    except Indisponible as erreur:
        raise HTTPException(503, str(erreur)) from erreur


app = FastAPI(title="Contrôle du champion horaire")
app.include_router(routeur)
