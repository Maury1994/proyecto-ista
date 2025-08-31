# proyecto_final/checks.py
import datetime as dt
import pandas as pd
from dagster import asset_check, AssetCheckResult

def _columns_missing(df: pd.DataFrame, cols: list[str]) -> list[str]:
    return [c for c in cols if c not in df.columns]

# -------------------- CHECKS DE ENTRADA --------------------

@asset_check(asset="leer_datos")
def max_date_not_future(leer_datos: pd.DataFrame) -> AssetCheckResult:
    if "date" not in leer_datos.columns:
        return AssetCheckResult(passed=False, description="Columna 'date' no existe")
    maxd = pd.to_datetime(leer_datos["date"], errors="coerce").max()
    if pd.isna(maxd):
        return AssetCheckResult(passed=False, description="max(date)=NaT")
    nota = "> hoy (advertencia)" if maxd.date() > dt.date.today() else "ok"
    return AssetCheckResult(passed=True, description=f"max(date)={maxd.date()} {nota}")

@asset_check(asset="leer_datos")
def keys_not_null(leer_datos: pd.DataFrame) -> AssetCheckResult:
    need = ["location", "date", "population"]
    miss = _columns_missing(leer_datos, need)
    if miss:
        return AssetCheckResult(passed=False, description=f"Faltan columnas: {miss}")
    nnull = int(leer_datos[need].isnull().any(axis=1).sum())
    return AssetCheckResult(passed=True, description=f"{nnull} filas con nulos en claves (advertencia)")

@asset_check(asset="leer_datos")
def unique_loc_date(leer_datos: pd.DataFrame) -> AssetCheckResult:
    need = ["location", "date"]
    miss = _columns_missing(leer_datos, need)
    if miss:
        return AssetCheckResult(passed=False, description=f"Faltan columnas: {miss}")
    dup = int(leer_datos.duplicated(subset=need).sum())
    return AssetCheckResult(passed=(dup == 0), description=f"duplicados (location,date): {dup}")

@asset_check(asset="leer_datos")
def population_positive(leer_datos: pd.DataFrame) -> AssetCheckResult:
    if "population" not in leer_datos.columns:
        return AssetCheckResult(passed=False, description="Falta 'population'")
    nonpos = int((pd.to_numeric(leer_datos["population"], errors="coerce") <= 0).sum())
    return AssetCheckResult(passed=(nonpos == 0), description=f"population<=0: {nonpos}")

@asset_check(asset="leer_datos")
def new_cases_nonnegative(leer_datos: pd.DataFrame) -> AssetCheckResult:
    if "new_cases" not in leer_datos.columns:
        return AssetCheckResult(passed=False, description="Falta 'new_cases'")
    neg = int((pd.to_numeric(leer_datos["new_cases"], errors="coerce") < 0).sum())
    return AssetCheckResult(passed=(neg == 0), description=f"new_cases<0: {neg}")

# -------------------- CHECKS DE SALIDA --------------------

@asset_check(asset="metrica_incidencia_7d")
def incidencia_en_rango(metrica_incidencia_7d: pd.DataFrame) -> AssetCheckResult:
    if "incidencia_7d" not in metrica_incidencia_7d.columns:
        return AssetCheckResult(passed=False, description="Falta 'incidencia_7d'")
    serie = pd.to_numeric(metrica_incidencia_7d["incidencia_7d"], errors="coerce")
    fuera = int(((serie < 0) | (serie > 2000)).sum())
    return AssetCheckResult(passed=(fuera == 0), description=f"fuera [0,2000]: {fuera}")

@asset_check(asset="metrica_factor_crec_7d")
def factor_crec_valido(metrica_factor_crec_7d: pd.DataFrame) -> AssetCheckResult:
    if "factor_crec_7d" not in metrica_factor_crec_7d.columns:
        return AssetCheckResult(passed=False, description="Falta 'factor_crec_7d'")
    serie = pd.to_numeric(metrica_factor_crec_7d["factor_crec_7d"], errors="coerce")
    invalidos = int(serie.isna().sum() + (~(serie.replace([float("inf"), -float("inf")], pd.NA) > 0)).sum())
    return AssetCheckResult(passed=True, description=f"⚠️ inválidos (NaN/inf/<=0): {invalidos}")

def get_all_checks():
    return [
        max_date_not_future,
        keys_not_null,
        unique_loc_date,
        population_positive,
        new_cases_nonnegative,
        incidencia_en_rango,
        factor_crec_valido,
    ]
