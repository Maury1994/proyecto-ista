# proyecto_final/def.py
from dagster import Definitions, AssetSelection, define_asset_job

# importa los assets (y checks) del módulo unificado
from .assets import (
    # assets de datos
    leer_datos,
    datos_procesados,
    # métricas
    metrica_incidencia_7d,
    metrica_factor_crec_7d,
    # perfilado, reportes, gráficos
    tabla_perfilado,
    reporte_excel_covid,
    grafica_incidencia_7d,
    grafica_factor_crec_7d,
    # checks (decorados con @asset_check dentro de assets.py)
    max_date_not_future,
    keys_not_null,
    unique_loc_date,
    population_positive,
    new_cases_nonnegative,
    incidencia_en_rango,
    factor_crec_valido,
)

# job que materializa todo
materialize_all = define_asset_job(
    name="materialize_all",
    selection=AssetSelection.all(),
)

defs = Definitions(
    assets=[
        leer_datos,
        datos_procesados,
        metrica_incidencia_7d,
        metrica_factor_crec_7d,
        tabla_perfilado,
        reporte_excel_covid,
        grafica_incidencia_7d,
        grafica_factor_crec_7d,
    ],
    asset_checks=[
        max_date_not_future,
        keys_not_null,
        unique_loc_date,
        population_positive,
        new_cases_nonnegative,
        incidencia_en_rango,
        factor_crec_valido,
    ],
    jobs=[materialize_all],
)
