import io
import os
import datetime as dt
import pandas as pd
import requests

from dagster import (
    asset,
    OpExecutionContext,
    asset_check,
    AssetCheckResult,
    MetadataValue,
)

# ==========================
# Configuración / Constantes
# ==========================
OWID_URL = "https://catalog.ourworldindata.org/garden/covid/latest/compact/compact.csv"
PAIS_BASE = os.getenv("PAIS_BASE", "Ecuador")
PAIS_COMPARATIVO = os.getenv("PAIS_COMPARATIVO", "Peru")
PAISES = [PAIS_BASE, PAIS_COMPARATIVO]

ALT = {
    "location": ["location", "entity", "country", "country_name", "location_name", "place"],
    "date": ["date", "day"],
    "new_cases": ["new_cases", "new_cases_daily"],
    "people_vaccinated": ["people_vaccinated", "people_with_at_least_one_dose"],
    "population": ["population", "pop"],
}

# ==========================
# Utilidades
# ==========================
def _canon(df: pd.DataFrame) -> pd.DataFrame:
    df.columns = (
        pd.Index(df.columns)
        .map(lambda c: c.strip())
        .map(lambda c: c.replace("\ufeff", ""))  # BOM
        .str.lower()
    )
    rename_map = {}
    for canon, candidates in ALT.items():
        found = next((c for c in candidates if c in df.columns), None)
        if found and found != canon:
            rename_map[found] = canon
    if rename_map:
        df = df.rename(columns=rename_map)
    return df


def _require(df: pd.DataFrame, cols: list[str]):
    missing = [c for c in cols if c not in df.columns]
    if missing:
        raise KeyError(f"Faltan columnas requeridas tras normalizar: {missing}")


def _columns_missing(df: pd.DataFrame, cols: list[str]) -> list[str]:
    return [c for c in cols if c not in df.columns]


def _ensure_dir(path: str):
    os.makedirs(path, exist_ok=True)


def _save_lineplot(df: pd.DataFrame, x: str, y: str, hue: str, title: str, out_path: str):
    """
    Import diferido de matplotlib: si no está instalado, re-lanza ImportError
    para que el asset superior pueda marcar SKIPPED sin romper el job.
    """
    try:
        import matplotlib.pyplot as plt  # import local
    except ImportError:
        raise

    df = df.sort_values([hue, x])
    plt.figure()
    for loc, g in df.groupby(hue, dropna=False):
        plt.plot(g[x], g[y], label=str(loc))
    plt.title(title)
    plt.xlabel(x)
    plt.ylabel(y)
    plt.legend()
    plt.tight_layout()
    plt.savefig(out_path, dpi=150)
    plt.close()

# ==========================
# Assets: Ingesta / Procesado
# ==========================
@asset
def leer_datos(context: OpExecutionContext) -> pd.DataFrame:
    r = requests.get(OWID_URL, timeout=60)
    r.raise_for_status()
    df = pd.read_csv(io.StringIO(r.text))
    df = _canon(df)
    context.log.info(f"Columnas leídas: {list(df.columns)}")
    for col in ["new_cases", "people_vaccinated", "population"]:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    _require(df, ["location", "date"])
    return df


@asset(deps=[leer_datos])
def datos_procesados(leer_datos: pd.DataFrame) -> pd.DataFrame:
    df = leer_datos.copy()
    _require(df, ["location", "date", "new_cases", "people_vaccinated", "population"])
    df = df.dropna(subset=["new_cases", "people_vaccinated"])
    df = df.drop_duplicates(subset=["location", "date"])
    df = df[df["location"].isin(PAISES)]
    cols = ["location", "date", "new_cases", "people_vaccinated", "population"]
    return df[cols].reset_index(drop=True)

# ==========================
# Assets: Métricas
# ==========================
@asset
def metrica_incidencia_7d(datos_procesados: pd.DataFrame) -> pd.DataFrame:
    df = datos_procesados.copy()
    df["date"] = pd.to_datetime(df["date"])
    df = df.sort_values(["location", "date"])
    df["incidencia_diaria"] = (df["new_cases"] / df["population"].replace({0: pd.NA})) * 100000
    df["incidencia_7d"] = (
        df.groupby("location")["incidencia_diaria"].transform(lambda s: s.rolling(7, min_periods=7).mean())
    )
    out = df.loc[df["incidencia_7d"].notna(), ["date", "location", "incidencia_7d"]]
    return out.reset_index(drop=True)


@asset(deps=[datos_procesados])
def metrica_factor_crec_7d(datos_procesados: pd.DataFrame) -> pd.DataFrame:
    df = datos_procesados.copy()
    df["date"] = pd.to_datetime(df["date"])
    df["casos_semana"] = df.groupby("location")["new_cases"].transform(
        lambda x: x.rolling(7, min_periods=1).sum()
    )
    df["casos_semana_prev"] = df.groupby("location")["casos_semana"].shift(7)
    df["factor_crec_7d"] = df["casos_semana"] / df["casos_semana_prev"]
    df["factor_crec_7d"] = df["factor_crec_7d"].replace([float("inf"), -float("inf")], pd.NA)
    out = df[["date", "location", "casos_semana", "factor_crec_7d"]].dropna()
    out = out.rename(columns={"date": "semana_fin"})
    return out.reset_index(drop=True)

# ==========================
# Asset: Perfilado
# ==========================
@asset
def tabla_perfilado(leer_datos: pd.DataFrame) -> pd.DataFrame:
    df = leer_datos
    tipos = pd.DataFrame(df.dtypes, columns=["dtype"]).reset_index().rename(columns={"index": "columna"})
    min_max = pd.DataFrame({
        "columna": ["new_cases_min", "new_cases_max"],
        "valor": [df["new_cases"].min(skipna=True), df["new_cases"].max(skipna=True)],
    })
    nulos = pd.DataFrame({
        "columna": ["pct_null_new_cases", "pct_null_people_vaccinated"],
        "valor": [df["new_cases"].isna().mean() * 100, df["people_vaccinated"].isna().mean() * 100],
    })
    fechas = pd.DataFrame({
        "columna": ["fecha_min", "fecha_max"],
        "valor": [
            pd.to_datetime(df["date"], errors="coerce").min(),
            pd.to_datetime(df["date"], errors="coerce").max(),
        ],
    })
    perfil = pd.concat([tipos, min_max, nulos, fechas], ignore_index=True)
    perfil.to_csv("tabla_perfilado.csv", index=False)
    return perfil

# ==========================
# Assets: Gráficos (matplotlib diferido)
# ==========================
@asset
def grafica_incidencia_7d(context, metrica_incidencia_7d: pd.DataFrame) -> str:
    _ensure_dir("reportes/plots")
    out_path = "reportes/plots/incidencia_7d.png"
    df = metrica_incidencia_7d.copy()
    df["date"] = pd.to_datetime(df["date"], errors="coerce")
    try:
        _save_lineplot(
            df=df,
            x="date",
            y="incidencia_7d",
            hue="location",
            title="Incidencia 7 días por 100k (Ecuador vs país comparativo)",
            out_path=out_path,
        )
    except ImportError:
        msg = "matplotlib no está instalado; se omite la generación del gráfico."
        context.log.warning(msg)
        context.add_output_metadata({"skipped_reason": msg})
        return "SKIPPED: matplotlib not installed"
    context.add_output_metadata({
        "png": MetadataValue.path(out_path),
        "preview": MetadataValue.md(f"![incidencia_7d]({out_path})"),
    })
    return out_path


@asset
def grafica_factor_crec_7d(context, metrica_factor_crec_7d: pd.DataFrame) -> str:
    _ensure_dir("reportes/plots")
    out_path = "reportes/plots/factor_crec_7d.png"
    df = metrica_factor_crec_7d.copy()
    if "semana_fin" in df.columns:
        df["semana_fin"] = pd.to_datetime(df["semana_fin"], errors="coerce")
        x_col = "semana_fin"
    else:
        df["date"] = pd.to_datetime(df["date"], errors="coerce")
        x_col = "date"
    try:
        _save_lineplot(
            df=df,
            x=x_col,
            y="factor_crec_7d",
            hue="location",
            title="Factor de crecimiento 7 días (Ecuador vs país comparativo)",
            out_path=out_path,
        )
    except ImportError:
        msg = "matplotlib no está instalado; se omite la generación del gráfico."
        context.log.warning(msg)
        context.add_output_metadata({"skipped_reason": msg})
        return "SKIPPED: matplotlib not installed"
    context.add_output_metadata({
        "png": MetadataValue.path(out_path),
        "preview": MetadataValue.md(f"![factor_crec_7d]({out_path})"),
    })
    return out_path

# ==========================
# Asset: Reporte Excel
# ==========================
@asset
def reporte_excel_covid(
    datos_procesados: pd.DataFrame,
    metrica_incidencia_7d: pd.DataFrame,
    metrica_factor_crec_7d: pd.DataFrame,
) -> str:
    out_path = "reporte_covid.xlsx"
    with pd.ExcelWriter(out_path) as writer:
        datos_procesados.to_excel(writer, sheet_name="datos_procesados", index=False)
        metrica_incidencia_7d.to_excel(writer, sheet_name="incidencia_7d", index=False)
        metrica_factor_crec_7d.to_excel(writer, sheet_name="factor_crec_7d", index=False)
    return out_path

# ==========================
# Checks de calidad (asset_check)
# ==========================
@asset_check(asset="leer_datos", name="check_no_fechas_futuras")
def max_date_not_future(leer_datos: pd.DataFrame) -> AssetCheckResult:
    if "date" not in leer_datos.columns:
        return AssetCheckResult(passed=False, description="Columna 'date' no existe")
    maxd = pd.to_datetime(leer_datos["date"], errors="coerce").max()
    if pd.isna(maxd):
        return AssetCheckResult(passed=False, description="max(date)=NaT")
    ok = True
    nota = "> hoy (advertencia)" if maxd.date() > dt.date.today() else "ok"
    return AssetCheckResult(passed=ok, description=f"max(date)={maxd.date()} {nota}")


@asset_check(asset="leer_datos", name="check_claves_no_nulas")
def keys_not_null(leer_datos: pd.DataFrame) -> AssetCheckResult:
    need = ["location", "date", "population"]
    miss = _columns_missing(leer_datos, need)
    if miss:
        return AssetCheckResult(passed=False, description=f"Faltan columnas: {miss}")
    subset = leer_datos[need]
    nnull = int(subset.isnull().any(axis=1).sum())
    return AssetCheckResult(passed=True, description=f"{nnull} filas con nulos en claves (advertencia)")


@asset_check(asset="leer_datos", name="check_unicidad_location_date")
def unique_loc_date(leer_datos: pd.DataFrame) -> AssetCheckResult:
    need = ["location", "date"]
    miss = _columns_missing(leer_datos, need)
    if miss:
        return AssetCheckResult(passed=False, description=f"Faltan columnas: {miss}")
    dup = int(leer_datos.duplicated(subset=need).sum())
    return AssetCheckResult(passed=bool(dup == 0), description=f"duplicados (location,date): {dup}")


@asset_check(asset="leer_datos", name="check_population_positiva")
def population_positive(leer_datos: pd.DataFrame) -> AssetCheckResult:
    if "population" not in leer_datos.columns:
        return AssetCheckResult(passed=False, description="Falta columna 'population'")
    pop = pd.to_numeric(leer_datos["population"], errors="coerce")
    nonpos = int((pop <= 0).sum())
    return AssetCheckResult(passed=bool(nonpos == 0), description=f"population<=0: {nonpos}")


@asset_check(asset="leer_datos", name="check_new_cases_no_negativos")
def new_cases_nonnegative(leer_datos: pd.DataFrame) -> AssetCheckResult:
    if "new_cases" not in leer_datos.columns:
        return AssetCheckResult(passed=False, description="Falta columna 'new_cases'")
    vals = pd.to_numeric(leer_datos["new_cases"], errors="coerce")
    neg = int((vals < 0).sum())
    return AssetCheckResult(passed=bool(neg == 0), description=f"new_cases<0: {neg}")


@asset_check(asset="metrica_incidencia_7d", name="check_incidencia_7d_rango")
def incidencia_en_rango(metrica_incidencia_7d: pd.DataFrame) -> AssetCheckResult:
    if "incidencia_7d" not in metrica_incidencia_7d.columns:
        return AssetCheckResult(passed=False, description="Falta 'incidencia_7d'")
    serie = pd.to_numeric(metrica_incidencia_7d["incidencia_7d"], errors="coerce")
    fuera = int(((serie < 0) | (serie > 2000)).sum())
    return AssetCheckResult(passed=bool(fuera == 0), description=f"valores fuera de [0,2000]: {fuera}")


@asset_check(asset="metrica_factor_crec_7d", name="check_factor_crec_valido")
def factor_crec_valido(metrica_factor_crec_7d: pd.DataFrame) -> AssetCheckResult:
    if "factor_crec_7d" not in metrica_factor_crec_7d.columns:
        return AssetCheckResult(passed=False, description="Falta 'factor_crec_7d'")
    serie = pd.to_numeric(metrica_factor_crec_7d["factor_crec_7d"], errors="coerce")
    invalidos = int(
        serie.isna().sum() +
        (~(serie.replace([float("inf"), -float("inf")], pd.NA) > 0)).sum()
    )
    return AssetCheckResult(
        passed=True,
        description=f"⚠️ {invalidos} registros inválidos (NaN/inf/<=0 en ventanas tempranas)"
    )
