# scripts/eda_manual.py
import argparse
import pandas as pd

def main(path_csv: str):
    df = pd.read_csv(path_csv)

    # Columnas del dataset de exceso de muertes
    col_excess = "Cumulative excess deaths per 100,000 people (central estimate)"
    col_covid = "Total confirmed deaths due to COVID-19 per 100,000 people"

    # Perfilado básico
    tipos = pd.DataFrame({"columna": df.columns, "dtype": [str(t) for t in df.dtypes]})
    min_excess = df[col_excess].min(skipna=True) if col_excess in df.columns else None
    max_excess = df[col_excess].max(skipna=True) if col_excess in df.columns else None
    min_covid = df[col_covid].min(skipna=True) if col_covid in df.columns else None
    max_covid = df[col_covid].max(skipna=True) if col_covid in df.columns else None
    pct_na_excess = df[col_excess].isna().mean() * 100 if col_excess in df.columns else None
    pct_na_covid = df[col_covid].isna().mean() * 100 if col_covid in df.columns else None
    date_min = pd.to_datetime(df["Day"]).min() if "Day" in df.columns else None
    date_max = pd.to_datetime(df["Day"]).max() if "Day" in df.columns else None

    resumen = pd.DataFrame([{
        "min_excess_100k": min_excess,
        "max_excess_100k": max_excess,
        "min_covid_deaths_100k": min_covid,
        "max_covid_deaths_100k": max_covid,
        "pct_na_excess_100k": pct_na_excess,
        "pct_na_covid_deaths_100k": pct_na_covid,
        "date_min": date_min,
        "date_max": date_max
    }])

    # Guarda el artefacto liviano solicitado
    resumen.to_csv("reportes/perfilado_inicial.csv", index=False)
    print("OK -> reportes/perfilado_inicial.csv")

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--csv", required=True, help="Ruta al CSV descargado manualmente")
    args = ap.parse_args()
    main(args.csv)
