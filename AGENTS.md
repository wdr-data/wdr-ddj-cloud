# AGENTS.md für wdr-ddj-cloud

## Projektzweck

Dieses Repository entwickelt und betreibt Python-Scraper, die über das
Serverless Framework auf AWS Lambda deployed werden. Ergebnisse liegen in S3
und werden über CloudFront beispielsweise für Datawrapper bereitgestellt.

## Setup und wichtige Befehle

- Python-Version aus `.python-version` verwenden (aktuell Python 3.13).
- Abhängigkeiten mit `uv sync --locked --dev` installieren.
- Für Serverless-Arbeiten zusätzlich `npm ci` ausführen; der Postinstall-Schritt
  wendet die Patches aus `patches/` an.
- Neuen Scraper möglichst mit `uv run manage new` anlegen.
- Scraper lokal mit `uv run manage test <module_name>` testen.
- Alle deployten Scraper lokal mit `uv run manage test-all` prüfen; dabei können
  externe APIs angesprochen werden.
- `serverless.yml` mit `uv run manage generate` erzeugen. Die Datei ist
  generiert und gitignoriert; Änderungen gehören in `serverless.part.yml`
  oder `scrapers_config.json`.
- Vor dem Abschluss mindestens `uv run ruff check <betroffene_pfade>` und
  `uv run ruff format --check <betroffene_pfade>` ausführen.

## Scraper-Konventionen

- Ein Scraper liegt unter `ddj_cloud/scrapers/<module_name>/`.
- Der Einstiegspunkt ist `ddj_cloud/scrapers/<module_name>/<module_name>.py`
  mit einer Funktion `run()`.
- Modulname, Ordnername und Dateiname müssen zusammenpassen.
- Zeitplan, Speicher, Kontakt und zusätzliche Umgebungsvariablen stehen in
  `scrapers_config.json`. `.copier-answers.yml` ist generierte Template-Datei
  und wird nicht manuell bearbeitet.
- Jede Scraper-README dokumentiert Datenquelle, Aktualisierungsfrequenz,
  Rate-Limits, benötigte Secrets und erzeugte Dateien.

## Konfiguration und Secrets

- Secrets werden über Umgebungsvariablen gelesen, nicht ins Git committet.
- Neue benötigte Variablen in `extra_env` des Scraper-Eintrags registrieren.
- Für lokale Tests kann die gitignorierte `.env` im Repo-Root verwendet werden;
  `manage test` lädt sie automatisch.
- API-Keys und Tokens niemals in Logs, Fehlermeldungen oder Commit Messages
  ausgeben.
- Für GitHub-Actions-Deployments müssen Secrets zusätzlich in GitHub hinterlegt
  und in `.github/workflows/deploy.yml` in den `env`-Block aufgenommen werden.

## Storage und Datenexporte

- Exporte möglichst über `ddj_cloud.utils.storage.upload_dataframe` oder
  `upload_file` schreiben; Dateischlüssel beginnen mit `<module_name>/`.
- Lokale Tests schreiben nach `local_storage/` statt nach AWS.
- Das Storage-Modul unterstützt Bytes und binäre Streams. Für große Dateien
  Streams verwenden; `ident` steuert bei Streams das Überspringen unveränderter
  Uploads.
- `list_files` benötigt einen nicht-leeren Prefix. `delete_file` ist destruktiv
  und nur nach ausdrücklicher Freigabe verwenden.
- Storage-Keys sind relative POSIX-Pfade; keine Pfade mit `..` oder absoluten
  Pfaden verwenden.
- Archivierung und CloudFront-Invalidierung nicht unbeabsichtigt ändern.

## Code-Stil

- Ruff-Konfiguration aus `pyproject.toml` beachten: Ziel Python 3.13,
  Line-Length 100, Import-Sortierung und die aktivierten Lint-Regeln.
- Vorhandenen Stil der jeweiligen Scraper-Dateien übernehmen und Diffs klein
  halten.
- Bei Änderungen am Lambda-Handler die aktuelle `sentry-sdk`-2.x-API verwenden.
- Fachliche Annahmen (Zeitzonen, Gasday-Definition, Vergleichszeiträume,
  fehlende Werte) im Code oder in der Scraper-README dokumentieren.

## Deployment und externe Systeme

- Pushen nach `main` deployt über GitHub Actions nach Staging, Pushen nach
  `production` nach Production.
- Keine Deployments, Datawrapper-Publishes, Löschungen oder anderen Änderungen
  an gemeinsamen Systemen ohne ausdrücklichen Auftrag ausführen.
- Für eine Datawrapper-Aktualisierung werden Chart-ID und Freigabe benötigt;
  zunächst reicht häufig ein geprüfter CSV-Export.

## Definition of Done

- Betroffener Code ist mit Ruff geprüft und formatiert.
- Der Scraper wurde lokal erfolgreich ausgeführt und die erzeugten Dateien
  wurden inhaltlich kontrolliert.
- Doku und `scrapers_config.json` sind konsistent.
- Es wurden keine Secrets committed und keine externen Systeme ohne Freigabe
  verändert.
