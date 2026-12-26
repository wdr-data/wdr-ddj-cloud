# Gasspeicher

**Contact:** Jan Eggers (jan.eggers@fm.wdr.de)

Tagesaktuelle Füllstände der europäischen Gasspeicher von der AGSI-Plattform
(GIE, https://agsi.gie.eu): Länder-Übersicht, deutsche Speicher mit Koordinaten,
Zeitreihen für EU und Deutschland sowie eine grafikfertige Deutschland-Datei für
Datawrapper.

## Datenquelle und Aktualität

Die Daten kommen aus der AGSI-API (`https://agsi.gie.eu/api`), nicht aus ALSI
(das ist die LNG-Plattform). Die API ist täglich, nicht echtzeitfähig: Sie
publiziert den Stand zum Ende des vergangenen Gasdays um 19:30 und 23:00 Uhr CET.
Der Scraper ist für 05:00 und 17:00 Uhr Europe/Berlin vorgesehen; die technische
Umsetzung steht unter „Zeitplan“. Die API erlaubt maximal 60 Calls pro Minute;
die Paginierung ist entsprechend pausiert. Fachlich bleibt die Quelle täglich:
Der 17-Uhr-Lauf kann denselben Datenstand wie der 05-Uhr-Lauf liefern, weil AGSI
erst am Abend neue Werte publiziert.

Für die Nutzung ist `AGSI_API_KEY` als Umgebungsvariable erforderlich. Bei
Visualisierungen bitte die Quelle als „Quelle: GIE AGSI“ ausweisen.

## Ausgaben

Die CSV-Dateien werden über `ddj_cloud.utils.storage.upload_dataframe`, die
gemeinsame JSON-Metadatei über `ddj_cloud.utils.storage.upload_file` abgelegt:

| Datei | Inhalt |
|---|---|
| `gasspeicher/latest_countries.csv` | Aktueller Gasday für EU-/Non-EU-Aggregate und alle Länder |
| `gasspeicher/latest_facilities_de.csv` | Alle deutschen Facilities mit Unternehmen, Typ, Koordinaten und Füllstand |
| `gasspeicher/history_eu.csv` | Vollständige tägliche EU-Historie ab 2011 |
| `gasspeicher/history_de.csv` | Vollständige tägliche Deutschland-Historie ab 2011 |
| `gasspeicher/datawrapper_de.csv` | Grafikfertige tägliche Deutschland-Reihe mit 5-Jahres-Vergleich |
| `gasspeicher/datawrapper_countries.csv` | EU-Länderquerschnitt mit EU-Referenzzeile |
| `gasspeicher/datawrapper.json` | Gemeinsame externe Metadaten für alle drei Datawrapper-Grafiken |

## Datawrapper-Datei

`datawrapper_de.csv` enthält diese Spalten:

- `datum`: ISO-Datum, täglich von fünf Monaten vor heute bis einen Monat nach heute.
- `fuellstand_aktuell_prozent`: veröffentlichter AGSI-Füllstand für Deutschland.
  Die Reihe endet am neuesten verfügbaren Gasday; spätere Datumswerte bleiben leer.
- `fuellstand_min_5j_prozent`, `fuellstand_max_5j_prozent` und
  `fuellstand_avg_5j_prozent`: Minimum, Maximum und arithmetischer Mittelwert
  am selben Monat/Tag in den fünf unmittelbar vorherigen Kalenderjahren
  (`datum.year - 1` bis `datum.year - 5`). Beim 31.12.2026 sind das 2021–2025,
  beim 01.01.2027 dagegen 2022–2026. So bleiben die Vergleichswerte über den
  Jahreswechsel chronologisch anschlussfähig. Der 29. Februar wird in
  Nicht-Schaltjahren auf den 28. Februar abgebildet.

Der zukünftige Monat dient der Zeitachse und dem historischen Vergleichsbereich;
es wird **keine Prognose** berechnet. In Datawrapper `datum` als X-Achse und die
vier Prozentspalten als Serien verwenden. Minimum und Maximum können als
Bereichsgrenzen formatiert werden, der Durchschnitt als eigene Linie.

Auffällige Sprünge können auch aus AGSI-Schätz- oder Revisionswerten stammen.
Sie werden nicht künstlich geglättet; Details zum Plausibilitätscheck stehen in
`../gasspeicher/docs/recherche-agsi-api.md`.

## Länderquerschnitt

`datawrapper_countries.csv` ist fest auf **EU-Länder** gefiltert und bewusst auf
die zwei Spalten `land` und `fuellstand_aktuell_prozent` reduziert. Die
Länderzeilen sind absteigend nach dem aktuellen Füllstand sortiert. Non-EU-Länder,
Länder ohne aktuellen Wert (`status=N`) und Aggregatzeilen sind nicht enthalten.
Metadaten wie `region`, `land_code`, `gas_day` und `status` bleiben in
`latest_countries.csv` erhalten.

Als **letzte Datenzeile** steht `EU-Mittelwert` mit dem offiziellen,
kapazitätsgewichteten AGSI-EU-Aggregatwert in derselben Wertspalte. Beim
Datenstand 20.12.2026 lautet diese Zeile `EU-Mittelwert, 55,54`. Die Referenz
erscheint damit in Datawrapper als eigene Kategorie/Datenzeile, nicht als
konstante Spalte. Das ungewichtete Mittel der verfügbaren EU-Länder wäre
abweichend davon 61,37 %. Für die Grafik `land` als Kategorie und
`fuellstand_aktuell_prozent` als Wert verwenden.

## Externe Metadaten für Datawrapper

Für alle drei Datawrapper-Grafiken wird genau eine gemeinsame Datei
`gasspeicher/datawrapper.json` bereitgestellt. Sie enthält nur die zu
überschreibenden Metadaten:

```json
{"annotate":{"notes":["Stand: dd.mm.yyyy"]}}
```

`annotate.notes` ist wie in der Referenz ein Array. Der gemeinsame Stand wird
aus dem neuesten Gasday der AGSI-Momentaufnahme formatiert (`%d.%m.%Y`) und für
alle drei Grafiken identisch verwendet, nicht aus dem Datum des Scraper-Laufs.
So bleibt die Notiz auch bei verzögerter AGSI-Publikation korrekt.

## Öffentliche URLs

Im Staging sind die Dateien aus der Ausgaben-Tabelle unter
`https://staging.scrapers.data.wdr.de/gasspeicher/` abrufbar. Für Production
werden sie nach einem Deployment unter
`https://prod.scrapers.data.wdr.de/gasspeicher/` bereitgestellt. Die Uploads
verwenden `public-read` und lösen bei Änderungen eine CloudFront-Invalidierung
aus. Unveränderte Dateien werden vom Storage-Vergleich übersprungen.

Die wichtigsten Adressen für Datawrapper im Staging sind:

| Inhalt | Öffentliche URL |
|---|---|
| EU-Ländervergleich mit Referenzzeile | `https://staging.scrapers.data.wdr.de/gasspeicher/datawrapper_countries.csv` |
| Deutschland-Zeitreihe | `https://staging.scrapers.data.wdr.de/gasspeicher/datawrapper_de.csv` |
| Deutsche Speicher als Karten-Datenquelle | `https://staging.scrapers.data.wdr.de/gasspeicher/latest_facilities_de.csv` |
| Gemeinsame Metadaten für alle drei Grafiken | `https://staging.scrapers.data.wdr.de/gasspeicher/datawrapper.json` |

Für Production wird `staging` im Hostnamen durch `prod` ersetzt. Die übrigen
Dateien aus der Ausgaben-Tabelle liegen unter demselben Prefix. In Datawrapper
die CSV-URL als **externe Datenquelle / Link external dataset** und bei allen
drei Grafiken dieselbe JSON-URL als **External metadata / `external-metadata`**
verknüpfen;
der Scraper publiziert nicht selbst über die Datawrapper-API. Die Schemas und
die Dateinamen müssen dafür stabil bleiben.

**Aktueller Stand:** Der Eintrag steht auf `deploy: true`; Staging ist deployed.
Die CSVs und die gemeinsame JSON sind öffentlich abrufbar. Beim Abruf am
24.12.2026 lieferte die JSON HTTP 200 mit `Stand: 22.12.2026`. Für Datawrapper
sind die oben genannten CSV- und JSON-URLs zu verwenden.

## Zeitplan

`scrapers_config.json` enthält zwei Custom-Events, die erst mit `deploy: true`
wirksam werden:

- `cron(0 4,16 * * ? *)` – 04:00 und 16:00 UTC
- `cron(0 3,15 * * ? *)` – 03:00 und 15:00 UTC

Ein Zeitwächter im Scraper führt nur bei lokaler Stunde 05 oder 17 einen
Datenlauf aus. Die Zuordnung über das ganze Jahr ist damit:

| Saison | Tatsächlich ausgeführte Trigger |
|---|---|
| Winter (CET) | 04:00 und 16:00 UTC = 05:00 und 17:00 Uhr |
| Sommer (CEST) | 03:00 und 15:00 UTC = 05:00 und 17:00 Uhr |

Die jeweils anderen beiden Trigger werden ohne AGSI-API-Aufruf übersprungen.
Es gibt also vier Lambda-Trigger, aber genau **zwei Datenläufe pro Tag**. Lokale
Tests über `manage test` umgehen den Zeitwächter und können jederzeit laufen.
Maßgeblich für den Zeitplan ist `scrapers_config.json`. Das Copier-Schema kann
nur ein Intervall speichern; `.copier-answers.yml` bildet daher nur das erste
Cron-Event ab. Das zweite Event `cron(0 3,15 * * ? *)` wird ausschließlich in
`scrapers_config.json` gepflegt.

## Lokal testen

Der Key liegt beim Projekt außerhalb des Repos. Aus dem Repo-Root:

```bash
set -a
source ../gasspeicher/.env
set +a
uv run manage test gasspeicher
```

Alternativ kann `AGSI_API_KEY` in der gitignorierten `.env` im Repo-Root stehen.
Lokale Ausgaben landen unter `local_storage/gasspeicher/`; es wird nichts nach AWS
geladen.

## Deployment

Der Eintrag in `scrapers_config.json` registriert `AGSI_API_KEY` unter `extra_env`
und ist auf `deploy: true` gesetzt. Die Mapping-Zeile
`AGSI_API_KEY: ${{ secrets.AGSI_API_KEY }}` ist in `.github/workflows/deploy.yml`
enthalten; der Key wird aus dem GitHub-Actions-Secret gelesen. Damit werden auch
die beiden Zeitplan-Events und die öffentlichen Datei-URLs aktiviert. Für den
URL-basierten Datawrapper-Weg ist kein Datawrapper-Token erforderlich; ein
API-Publish ist nicht Teil dieses Scrapers. `serverless.yml` wird mit
`uv run manage generate` erzeugt und nicht manuell gepflegt.
