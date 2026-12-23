"""Tagesaktuelle Gasspeicher-Füllstände von der GIE-AGSI-Plattform.

Datenquelle: AGSI (Aggregated Gas Storage Inventory) unter https://agsi.gie.eu.
Die API liefert Tagesdaten zum Ende des vergangenen Gasdays, publiziert täglich
um 19:30 und 23:00 Uhr CET (keine Echtzeit-Daten). API-Doku:
GIE_API_documentation_v013.pdf, Recherche-Notizen: ../gasspeicher/docs.
"""

import json
import os
import time

import pandas as pd
import requests

from ddj_cloud.utils.date_and_time import local_now, local_today
from ddj_cloud.utils.storage import upload_dataframe, upload_file

API_BASE = "https://agsi.gie.eu/api"
PAGE_SIZE = 300  # Maximum laut API-Doku
REQUEST_PAUSE_SECONDS = 2.0  # Puffer zum Rate-Limit von max. 60 API-Calls pro Minute
PAGE_RETRIES = 3
HISTORY_FROM: str | None = None  # z. B. "2021-01-01", um die Zeitreihen zu begrenzen
SCHEDULE_HOURS_BERLIN = {5, 17}

CHART_MONTHS_BACK = 5
CHART_MONTHS_FORWARD = 1
CHART_COMPARISON_YEARS = 5
CHART_COLUMNS = [
    "datum",
    "fuellstand_aktuell_prozent",
    "fuellstand_min_5j_prozent",
    "fuellstand_max_5j_prozent",
    "fuellstand_avg_5j_prozent",
]
COUNTRY_CHART_COLUMNS = ["land", "fuellstand_aktuell_prozent"]
COUNTRY_NAMES_DE = {
    "AT": "Österreich",
    "BE": "Belgien",
    "BG": "Bulgarien",
    "HR": "Kroatien",
    "CZ": "Tschechien",
    "DK": "Dänemark",
    "FR": "Frankreich",
    "DE": "Deutschland",
    "HU": "Ungarn",
    "IE": "Irland",
    "IT": "Italien",
    "LV": "Lettland",
    "NL": "Niederlande",
    "PL": "Polen",
    "PT": "Portugal",
    "RO": "Rumänien",
    "SK": "Slowakei",
    "ES": "Spanien",
    "SE": "Schweden",
    "GB": "Vereinigtes Königreich (Pre-Brexit)",
    "RS": "Serbien",
    "UA": "Ukraine",
    "GB*": "Vereinigtes Königreich (Post-Brexit)",
}

# Abbildung der API-Felder auf unsere Spaltennamen (Einheiten in den Namen)
COLUMN_MAP = {
    "gasDayStart": "gas_day",
    "gasInStorage": "gas_in_storage_twh",
    "workingGasVolume": "working_gas_volume_twh",
    "full": "full_percent",
    "status": "status",
    "injection": "injection_gwh_d",
    "withdrawal": "withdrawal_gwh_d",
    "netWithdrawal": "net_withdrawal_gwh_d",
    "injectionCapacity": "injection_capacity_gwh_d",
    "withdrawalCapacity": "withdrawal_capacity_gwh_d",
    "contractedCapacity": "contracted_capacity_twh",
    "availableCapacity": "available_capacity_twh",
    "consumption": "consumption_twh",
    "consumptionFull": "consumption_full_percent",
    "updatedAt": "updated_at",
}

# Die API liefert Zahlen als Strings ("-" bzw. "" = keine Daten)
NUMERIC_COLUMNS = [
    "gas_in_storage_twh",
    "working_gas_volume_twh",
    "full_percent",
    "injection_gwh_d",
    "withdrawal_gwh_d",
    "net_withdrawal_gwh_d",
    "injection_capacity_gwh_d",
    "withdrawal_capacity_gwh_d",
    "contracted_capacity_twh",
    "available_capacity_twh",
    "consumption_twh",
    "consumption_full_percent",
    "longitude",
    "latitude",
]


def _api_get(params: dict | None = None) -> dict:
    api_key = os.environ.get("AGSI_API_KEY")
    if not api_key:
        msg = "Umgebungsvariable AGSI_API_KEY fehlt (API-Key von https://agsi.gie.eu/account)."
        raise RuntimeError(msg)

    response = requests.get(
        API_BASE,
        params=params,
        headers={"x-key": api_key},
        timeout=60,
    )
    response.raise_for_status()
    result = response.json()
    if not isinstance(result, dict) or "data" not in result:
        msg = f"Unerwartete AGSI-Antwort: {str(result)[:500]}"
        raise RuntimeError(msg)
    return result


def _value_fields(entry: dict) -> dict:
    """Überträgt die Messwerte eines API-Eintrags in unsere Spaltennamen."""
    return {target: entry.get(source) for source, target in COLUMN_MAP.items()}


def _finalize(df: pd.DataFrame) -> pd.DataFrame:
    for column in NUMERIC_COLUMNS:
        if column in df.columns:
            df[column] = pd.to_numeric(df[column], errors="coerce")
    return df


def _read_history_page(query: dict, page: int) -> tuple[list[dict], int]:
    """Liest eine vollständige Seite und wiederholt unvollständige Responses."""
    for attempt in range(PAGE_RETRIES):
        result = _api_get(query)
        page_entries = result.get("data")
        try:
            last_page = int(result["last_page"])
        except (KeyError, TypeError, ValueError):
            last_page = 0

        complete = (
            isinstance(page_entries, list)
            and bool(page_entries)
            and last_page >= page
            and (page == last_page or len(page_entries) == PAGE_SIZE)
        )
        if complete:
            return page_entries, last_page

        if attempt < PAGE_RETRIES - 1:
            time.sleep(REQUEST_PAUSE_SECONDS)

    msg = f"AGSI-Seite {page} ist nach {PAGE_RETRIES} Versuchen unvollständig."
    raise RuntimeError(msg)


def _iter_history(params: dict) -> list[dict]:
    """Holt eine komplette Zeitreihe seitenweise (Paginierung der API)."""
    entries = []
    page = 1

    while True:
        query = {**params, "page": page, "size": PAGE_SIZE}
        if HISTORY_FROM is not None:
            query["from"] = HISTORY_FROM

        page_entries, last_page = _read_history_page(query, page)
        entries.extend(page_entries)

        if page >= last_page:
            break

        page += 1
        time.sleep(REQUEST_PAUSE_SECONDS)

    return entries


def fetch_latest_countries(tree: dict) -> pd.DataFrame:
    """Momentaufnahme aller Länder plus EU-/Non-EU-Aggregate aus dem API-Baum."""
    rows = []

    for region in tree.get("data", []):
        region_name = "EU" if region.get("code") == "eu" else "Non-EU"

        # Aggregat-Zeile der Region (EU gesamt bzw. Non-EU gesamt)
        rows.append(
            {
                "region": region_name,
                "country_code": region.get("code"),
                "country": region.get("name"),
                **_value_fields(region),
            }
        )

        for country in region.get("children", []):
            rows.append(
                {
                    "region": region_name,
                    "country_code": country.get("code"),
                    "country": country.get("name"),
                    **_value_fields(country),
                }
            )

    return _finalize(pd.DataFrame(rows))


def fetch_latest_facilities_de(tree: dict) -> pd.DataFrame:
    """Momentaufnahme aller deutschen Speicher (Facilities) aus dem API-Baum."""
    rows = []

    for region in tree.get("data", []):
        for country in region.get("children", []):
            if country.get("code") != "DE":
                continue

            for company in country.get("children", []):
                for facility in company.get("children", []):
                    rows.append(
                        {
                            "facility": facility.get("name"),
                            "facility_eic": facility.get("code"),
                            "company": company.get("name"),
                            "company_eic": company.get("code"),
                            "type": facility.get("type"),
                            "longitude": facility.get("longitude"),
                            "latitude": facility.get("latitude"),
                            **_value_fields(facility),
                        }
                    )

    return _finalize(pd.DataFrame(rows))


def fetch_history(params: dict) -> pd.DataFrame:
    """Vollständige Zeitreihe (z. B. {"type": "eu"} oder {"country": "de"})."""
    entries = _iter_history(params)
    if not entries:
        msg = f"Keine Daten für AGSI-Abfrage {params}."
        raise RuntimeError(msg)

    df = _finalize(pd.DataFrame([_value_fields(entry) for entry in entries]))
    df = df.drop_duplicates(subset=["gas_day"], keep="first")

    # Aufsteigend nach Gasday sortieren (ISO-Strings sortieren chronologisch)
    return df.sort_values("gas_day").reset_index(drop=True)


def _comparison_date(date: pd.Timestamp, year: int) -> pd.Timestamp:
    """Gleicher Monat und Tag in einem anderen Jahr; 29. Februar -> 28. Februar."""
    try:
        return date.replace(year=year)
    except ValueError:
        return date.replace(year=year, day=28)


def build_datawrapper_de(history: pd.DataFrame) -> pd.DataFrame:
    """Baut die tägliche Deutschland-Datei für eine Datawrapper-Liniengrafik.

    Die Ist-Reihe endet am neuesten vorhandenen Gasday. Die Datumsspalte reicht
    von fünf Monaten vor heute bis einen Monat nach heute; künftige Ist-Werte
    bleiben leer. Minimum, Maximum und Mittelwert verwenden für jedes Datum die
    fünf unmittelbar vorherigen Kalenderjahre am selben Monat/Tag. Dadurch bleiben
    die Vergleichswerte auch über einen Jahreswechsel chronologisch anschlussfähig.
    """
    if history.empty:
        msg = "Keine Deutschland-Historie für die Datawrapper-Datei vorhanden."
        raise RuntimeError(msg)

    history = history.copy()
    history["gas_day"] = pd.to_datetime(history["gas_day"], errors="coerce")
    history = history.dropna(subset=["gas_day"])
    history = history.drop_duplicates(subset=["gas_day"], keep="first")
    history = history.sort_values("gas_day")

    latest_day = history["gas_day"].max()
    values_by_day = history.set_index("gas_day")["full_percent"].to_dict()

    today = pd.Timestamp(local_today())
    start = today - pd.DateOffset(months=CHART_MONTHS_BACK)
    end = today + pd.DateOffset(months=CHART_MONTHS_FORWARD)
    dates = pd.date_range(start=start, end=end, freq="D")

    rows = []
    for date in dates:
        current = values_by_day.get(date)
        current = None if date > latest_day or pd.isna(current) else round(float(current), 2)

        comparison_values = []
        for years_back in range(1, CHART_COMPARISON_YEARS + 1):
            comparison_date = _comparison_date(date, date.year - years_back)
            value = values_by_day.get(comparison_date)
            if pd.notna(value):
                comparison_values.append(float(value))

        rows.append(
            {
                "datum": date.strftime("%Y-%m-%d"),
                "fuellstand_aktuell_prozent": current,
                "fuellstand_min_5j_prozent": (
                    round(min(comparison_values), 2) if comparison_values else None
                ),
                "fuellstand_max_5j_prozent": (
                    round(max(comparison_values), 2) if comparison_values else None
                ),
                "fuellstand_avg_5j_prozent": (
                    round(sum(comparison_values) / len(comparison_values), 2)
                    if comparison_values
                    else None
                ),
            }
        )

    return pd.DataFrame(rows, columns=CHART_COLUMNS)


def build_datawrapper_countries(countries: pd.DataFrame) -> pd.DataFrame:
    """Baut den EU-Länderquerschnitt mit der EU-Referenz als letzter Zeile.

    Die Grafikdatei hat bewusst nur die Spalten ``land`` und
    ``fuellstand_aktuell_prozent``. Metadaten bleiben in ``latest_countries.csv``.
    Der EU-Mittelwert ist der kapazitätsgewichtete AGSI-Aggregatwert, nicht das
    ungewichtete Mittel der Länderprozente.
    """
    eu_rows = countries.loc[countries["country_code"].eq("eu")]
    eu_value = (
        pd.to_numeric(eu_rows.iloc[0]["full_percent"], errors="coerce")
        if not eu_rows.empty
        else None
    )
    if eu_value is None or pd.isna(eu_value):
        msg = "Kein aktueller EU-Aggregatwert für den Ländervergleich vorhanden."
        raise RuntimeError(msg)

    rows = countries.loc[
        countries["region"].eq("EU")
        & ~countries["country_code"].isin(["eu", "ne"])
        & countries["full_percent"].notna()
    ].copy()
    rows["land"] = rows["country_code"].map(COUNTRY_NAMES_DE).fillna(rows["country"])
    rows = rows.rename(columns={"full_percent": "fuellstand_aktuell_prozent"})
    rows = rows.sort_values("fuellstand_aktuell_prozent", ascending=False)

    reference_row = pd.DataFrame(
        [
            {
                "land": "EU-Mittelwert",
                "fuellstand_aktuell_prozent": round(float(eu_value), 2),
            }
        ]
    )
    return pd.concat(
        [rows[COUNTRY_CHART_COLUMNS], reference_row],
        ignore_index=True,
    )


def build_datawrapper_metadata(df: pd.DataFrame) -> dict:
    """Baut externe Datawrapper-Metadaten aus dem neuesten Gasday der Daten."""
    gas_days = pd.to_datetime(df["gas_day"], errors="coerce").dropna()
    if gas_days.empty:
        msg = "Keine gültigen Gasdays für die Datawrapper-Metadaten vorhanden."
        raise RuntimeError(msg)

    stand = gas_days.max().strftime("%d.%m.%Y")
    return {"annotate": {"notes": [f"Stand: {stand}"]}}


def _upload_public(df: pd.DataFrame, filename: str) -> None:
    """Öffentliche CSV mit Invalidierung des CloudFront-Caches schreiben."""
    upload_dataframe(
        df,
        filename,
        acl="public-read",
        create_cloudfront_invalidation=True,
    )


def _upload_public_json(metadata: dict, filename: str) -> None:
    """Öffentliche JSON-Metadaten mit CloudFront-Invalidierung schreiben."""
    content = json.dumps(metadata, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    upload_file(
        content,
        filename,
        content_type="application/json",
        acl="public-read",
        create_cloudfront_invalidation=True,
    )


def _should_run() -> bool:
    """Lokal immer laufen; deployed nur zur lokalen Stunde 05 oder 17 Uhr."""
    if os.environ.get("USE_LOCAL_STORAGE") or not os.environ.get("STAGE"):
        return True
    return local_now().hour in SCHEDULE_HOURS_BERLIN


def run():
    if not _should_run():
        print(f"Skipping gasspeicher outside 05:00/17:00 Europe/Berlin: {local_now().isoformat()}")
        return

    # Baumstruktur wie auf der AGSI-Startseite: Region -> Land -> Unternehmen -> Facility
    tree = _api_get()

    df_countries = fetch_latest_countries(tree)
    _upload_public(df_countries, "gasspeicher/latest_countries.csv")

    df_datawrapper_countries = build_datawrapper_countries(df_countries)
    _upload_public(df_datawrapper_countries, "gasspeicher/datawrapper_countries.csv")

    df_facilities_de = fetch_latest_facilities_de(tree)
    _upload_public(df_facilities_de, "gasspeicher/latest_facilities_de.csv")

    df_history_eu = fetch_history({"type": "eu"})
    _upload_public(df_history_eu, "gasspeicher/history_eu.csv")

    df_history_de = fetch_history({"country": "de"})
    _upload_public(df_history_de, "gasspeicher/history_de.csv")

    df_datawrapper_de = build_datawrapper_de(df_history_de)
    _upload_public(df_datawrapper_de, "gasspeicher/datawrapper_de.csv")
    _upload_public_json(
        build_datawrapper_metadata(df_countries),
        "gasspeicher/datawrapper.json",
    )
