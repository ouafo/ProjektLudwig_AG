# Währungsrisiko-Frühwarnsystem für die Ludwig AG

Hybride Batch- und Streaming-Datenarchitektur auf **Microsoft Azure** zur kontinuierlichen Überwachung von Fremdwährungsrisiken (`USD`, `GBP`, `CNY` gegenüber `EUR`) in laufenden internationalen Maschinenbauprojekten.

Wechselkursschwankungen wirken sich direkt auf offene Kundenforderungen, Materialkosten in Fremdwährung und geplante Projektgewinne aus. Das System verknüpft sekündliche Marktdaten mit wöchentlich wachsenden Projektstammdaten (ca. 10 neue Projekte/Woche), berechnet laufend Prognosegewinne sowie benötigte Risikoreserven (`grün`, `gelb`, `rot`), versendet automatisierte Warn-E-Mails und stellt alle Kennzahlen in einem interaktiven Power-BI-Dashboard bereit.

---

## Systemarchitektur

```mermaid
flowchart LR
    subgraph Batch["Batch-Pfad (Historie & Projektstammdaten)"]
        YF_H["Yahoo Finance<br/>(Tageskurse ab 01.01.2026)"] --> HL["historie_laden.py"]
        GEN["generate_projekte.py<br/>+ verteilung.json"] --> XLS["Stammdaten.xlsx / CSV"]
        XLS --> ADLS["Azure Data Lake<br/>Storage Gen2"]
        ADLS --> ADF["Azure Data Factory<br/>(Copy Pipeline)"]
    end

    subgraph Stream["Streaming-Pfad (Echtzeit-Kurse)"]
        YF_L["Yahoo Finance<br/>(Live-Kurse / 1s)"] --> KS["kurs_sender.py"]
        KS --> EVH["Azure Event Hubs<br/>(evh-kurse)"]
        EVH --> ASA["Azure Stream Analytics<br/>(5s Sliding / 1m Tumbling)"]
    end

    HL --> SQL[("Azure SQL Database<br/>(Serverless)")]
    ADF --> SQL
    ASA --> SQL

    ASA -- "Output: sql_alarm" --> MON["Azure Monitor Alerts"]
    MON --> MAIL["E-Mail-Benachrichtigung"]
    SQL --> PBI["Power BI Dashboard<br/>(DirectQuery / Import)"]
```

### Architekturkomponenten im Überblick

| Schicht | Azure-Dienst / Datei | Aufgabe |
| :--- | :--- | :--- |
| **Ingestion (Streaming)** | `kurs_sender.py` + **Azure Event Hubs** | Sekündlicher Abruf von `USD`, `GBP` und `CNY` (259.200 Events/Tag) und Entkopplung über `evh-kurse` (inkl. optionalem Avro-Capture in ADLS Gen2). |
| **Ingestion (Batch)** | `historie_laden.py`, `generate_projekte.py` + **Azure Data Factory** | Einmaliger Backfill historischer Tageskurse ab `01.01.2026`, Generierung/Pflege der Projektstammdaten (`Stammdaten.xlsx`, `verteilung.json`) und Batch-Import nach Azure SQL. |
| **Processing & Rules** | **Azure Stream Analytics** | Event-Time-Verarbeitung (`TIMESTAMP BY`), 5-Sekunden-Gleitfenster zur Kursglättung, Reference-Join mit `dbo.projekte` sowie 1-Minuten-Tumbling-Windows für die DB-Persistierung. |
| **Storage** | **Azure SQL Database** & **ADLS Gen2** | Relationale Speicherung in `dbo.projekte`, `dbo.kursereignisse`, `dbo.projekt_status_aktuell` und `dbo.alarm`; Rohdaten- und Archivablage im Data Lake. |
| **Alerting** | **Azure Monitor Alerts** | Ereignisgesteuerte E-Mail-Benachrichtigung bei kritischen Reserveengpässen (`risiko_status` = `gelb` oder `rot` auf Ausgang `sql_alarm`). |
| **Visualization** | **Power BI** | Interaktives Management-Dashboard zur Überwachung von Projektmargen, Reserveauslastung, Wechselkursverläufen und aktiven Warnmeldungen. |

---

## Repository-Struktur

```text
├── .github/                  # GitHub-Workflows und Repository-Konfiguration
├── .vscode/                  # Lokale VS-Code-Einstellungen
├── .env.example              # Vorlage für Azure-Connection-Strings und SQL-Zugangsdaten
├── .gitignore                # Ausschluss lokaler Secrets (.env) und temporärer Dateien
├── README.md                 # Projektdokumentation & Architekturübersicht
├── Stammdaten.xlsx           # Projektstammdaten der Maschinenbauprojekte
├── generate_projekte.py      # Skript zur Generierung neuer Wochenprojekte (~10 Projekte/Woche)
├── historie_laden.py         # Einmaliger Import historischer Tageskurse ab 01.01.2026
├── kurs_sender.py            # Sekündlicher Live-Kurs-Producer für Azure Event Hubs
└── verteilung.json           # Statistische Verteilungsparameter für die Projektgenerierung
```

---

## Quickstart & Einrichtung

### 1. Azure-Infrastruktur & Datenbankschema vorbereiten
1. Ressourcengruppe (`rg-ludwig-<initials>`), **Data Lake Storage Gen2** (Container: `stammdaten`, `archiv`, `capture`), **Event Hubs Namespace** (`evh-kurse`) und **Azure SQL Database** (Serverless, Auto-Pause: `1 hour`) in der Region `Germany West Central` anlegen.
2. Client-IPv4-Adresse sowie *Azure Services* in der SQL-Firewall freigeben.
3. Im SQL Query Editor die Zieltabellen `dbo.projekte`, `dbo.kursereignisse`, `dbo.projekt_status_aktuell` und `dbo.alarm` anlegen.

### 2. Lokale Python-Umgebung konfigurieren
```bash
conda create -n datasci python=3.11 -y
conda activate datasci
pip install azure-eventhub yfinance pandas pymssql python-dotenv openpyxl
```

Erstelle eine lokale `.env`-Datei auf Basis von `.env.example`:
```bash
cp .env.example .env
```

Trage deine Zugangsdaten in `.env` ein:
```env
EVENT_HUB_CONN_STR="<DEIN_EVENT_HUB_CONNECTION_STRING>"
EVENT_HUB_NAME="evh-kurse"
SQL_SERVER="sql-ludwig-<initials>.database.windows.net"
SQL_DATABASE="db-ludwig-<initials>"
SQL_USER="<DEIN_SQL_ADMIN>"
SQL_PASSWORD="<DEIN_SQL_PASSWORT>"
```

### 3. Batch-Daten & Streaming-Pipeline starten
1. **Historie laden (einmalig):** Lädt alle Tagesschlusskurse vom `01.01.2026` bis gestern (inkl. Wochenend-Auffüllung) direkt in `dbo.kursereignisse`:
   ```bash
   python3 historie_laden.py
   ```
2. **Projektstammdaten generieren & importieren:** Neue Wochenprojekte auf Basis von `verteilung.json` erzeugen bzw. `Stammdaten.xlsx` über **Azure Data Factory** in `dbo.projekte` laden:
   ```bash
   python3 generate_projekte.py
   ```
3. **Stream Analytics starten:** Eingänge (`kurse` als Event Hub, `projekte` als SQL Reference Input) und Ausgänge (`sql-kursereignisse`, `sql_status`, `sql_alarm`) verknüpfen und den Job starten.
4. **Live-Kurs-Stream starten:**
   ```bash
   python3 kurs_sender.py
   ```
   *(Für eine Live-Demonstration mit simuliertem 12-%-Kurseinbruch des US-Dollars ab Sekunde 25 kann in `kurs_sender.py` der Parameter `enable_schock_test=True` gesetzt werden.)*

---

## Dashboard-Visualisierung (Power BI)

Zur fachlichen Auswertung für das Projektcontrolling wird **Power BI Desktop** direkt mit der Azure SQL Database verbunden.

### Verbindung & Datenmodell
1. In **Power BI Desktop** über **Daten abrufen $\rightarrow$ Azure $\rightarrow$ Azure SQL-Datenbank** den Server (`sql-ludwig-<initials>.database.windows.net`) und die Datenbank (`db-ludwig-<initials>`) angeben.
2. **Speichermodus:**
   * **DirectQuery** für `dbo.projekt_status_aktuell` und `dbo.alarm` (zeigt aktuelle Risikoänderungen ohne manuellen Import).
   * **Import** (oder DirectQuery) für `dbo.projekte` und `dbo.kursereignisse` (für schnelle Zeitreihen-Analysen ab dem `01.01.2026`).
3. **Beziehungen im Datenmodell:** `dbo.projekte[projekt_id]` (`1:*`) verknüpft mit `dbo.projekt_status_aktuell[projekt_id]` und `dbo.alarm[projekt_id]`.

### Visualisierungs-Komponenten
* **KPI-Karten (Management-Übersicht):** Anzahl aktiver Projekte, geplanter Gesamtgewinn vs. aktueller Prognosegewinn (`EUR`), durchschnittliche Reserveauslastung (`%`) sowie Anzahl kritischer Projekte (`gelb` / `rot`).
* **Projekt-Risikomatrix (`dbo.projekt_status_aktuell`):** Tabellarische Übersicht aller laufenden Projekte mit Ampel-Formatierung nach `risiko_status`, offener Forderungssumme in Euro (`offene_zahlungen_eur`), benötigter Risikoreserve (`benoetigte_reserve_eur`) und identifiziertem `warnungstyp` (`achtung`, `projektrisiko`, `kundenrisiko`, `zahlungsausfall`).
* **Wechselkurs-Monitoring (`dbo.kursereignisse`):** Liniendiagramm für `USD`, `GBP` und `CNY` (in EUR pro 1 Fremdwährung) über den gesamten Zeitraum vom `01.01.2026` bis zu den aktuellen Minutenwerten inkl. Referenzlinie für den jeweiligen `initial_kurs`.
* **Live-Alarm-Feed (`dbo.alarm`):** Chronologische Liste ausgelöster Warnmeldungen mit Filteroption nach Währung und Projekt-ID.

---

## Automatisiertes Alerting

Über **Azure Monitor Alerts** im Stream Analytics Job (`Monitoring -> Alerts`) überwacht eine Metrik-Regel den Ausgang `sql_alarm` (`Output Events > 0`, Auswertung jede Minute). Sobald mindestens ein Projekt in den Status `gelb` oder `rot` wechselt, löst die hinterlegte *Action Group* automatisch eine Warn-E-Mail an die Projektverantwortlichen aus.

---

## Kostenschonung (Clean-Up nach Tests)

> [!WARNING]
> Um das *Azure for Students*-Guthaben zu schonen, sollten nach jedem Testlauf folgende Schritte durchgeführt werden:
> 1. Den lokalen Producer `kurs_sender.py` im Terminal mit **`Strg + C`** beenden.
> 2. Den **Azure Stream Analytics Job** im Azure Portal über **"Stop job"** anhalten (Abrechnung erfolgt pro laufender Stunde).
> 3. Die **Azure SQL Database (Serverless)** wechselt nach 1 Stunde ohne Schreibzugriffe automatisch in den kostenlosen Pause-Modus.
