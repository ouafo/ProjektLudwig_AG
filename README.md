# Währungsrisiko-Frühwarnsystem für die Print Ludwig AG

Frühwarnsystem auf **Microsoft Azure**, das Fremdwährungsrisiken (`USD`, `GBP`, `CNY` gegenüber `EUR`) in laufenden internationalen Projekten überwacht. Es verbindet eine periodische Batch-Verarbeitung der Projektdaten mit einer Echtzeitauswertung der Wechselkurse (Lambda-Architektur) und meldet, wenn die Gewinnreserve eines Projekts durch Kursbewegungen aufgebraucht wird.

Das Projekt ist im Rahmen des Vertiefungsprojekts *Data Engineering* im Master Wirtschaftsinformatik an der Hochschule für Wirtschaft und Gesellschaft Ludwigshafen entstanden. Die Print Ludwig AG ist ein fiktives Unternehmen. Die Projektdaten sind simuliert, die Wechselkurse sind reale Marktdaten von Yahoo Finance.

---

## Use Case

Die Print Ludwig AG führt für Kunden in den USA, in Großbritannien und in China mehrmonatige Digitalisierungsprojekte im Druckbereich durch. Die Kunden zahlen in ihrer Landeswährung, die Kosten fallen überwiegend in Euro an, und ein Teil des Materials wird in Fremdwährung bezogen. Ändert sich der Kurs zwischen Vertragsabschluss und Zahlung, ändert sich der Gewinn des Projekts. Jedes Projekt kalkuliert deshalb eine Gewinnreserve ein. Ob sie ausreicht, zeigt eine periodische Auswertung bisher erst spät.

Das System beantwortet laufend folgende Fragen:

1. Welchen Gewinn erwartet die Ludwig AG je Projekt beim aktuellen Kurs?
2. Wie viel der Gewinnreserve ist bereits verbraucht (Ampel `grün`, `gelb`, `rot`)?
3. Geht das Risiko vom Kurs, von der Zahlungsmoral des Kunden oder vom Projektverlauf aus?
4. Wie entwickelt sich das Risiko im Zeitverlauf, und wann wechselt der Status?
5. Welches finanzielle Ergebnis hat ein Abbruch durch den Kunden?

Bei jedem Statuswechsel entsteht ein Alarm, der per E-Mail verschickt wird. Alle Kennzahlen stehen in einem Power-BI-Dashboard bereit.


## Inhalt dieses repositories

```text
ProjektLudwig_AG
├── .github/workflows/
│   └── neue_projekte.yml     # GitHub Action: wöchentlich neue Projekte erzeugen und hochladen
├── .vscode/                  # lokale Editor-Einstellungen
├── .env.example              # Vorlage für Zugangsdaten (nach .env kopieren)
├── .gitignore                # schließt .env und temporäre Dateien aus
├── generate_projekte.py      # Generator für Projekt-CSV-Dateien
├── historie_laden.py         # einmaliger Import historischer Tageskurse
├── kurs_sender.py            # Live-Kurse an Azure Event Hubs senden
├── Stammdaten.xlsx           # Projektstammdaten für die Erstinitialisierung
├── verteilung.json           # Verteilungsparameter und Zähler für neue Projekte
└── README.md
```

| Datei | Zweck | Wird verwendet von |
| :--- | :--- | :--- |
| `generate_projekte.py` | Erzeugt Projekt-CSV-Dateien aus den Stammdaten (Modus `start`) oder generiert neue Projekte anhand einer gespeicherten Verteilung (Modus `neu`). Optional lädt es die CSV in den Blob Storage. | lokal, GitHub Action |
| `Stammdaten.xlsx` | Quelldatei für die einmalige Initialisierung. | `generate_projekte.py start` |
| `verteilung.json` | Verteilungsparameter und Ausgangszähler für den Modus `neu`. | `generate_projekte.py neu` |
| `historie_laden.py` | Lädt Tagesschlusskurse ab dem 01.01.2026 (mit Wochenend-Auffüllung) in die Tabelle `dbo.kursereignisse`, damit die Rückrechnung und das Dashboard eine Kurshistorie haben. | einmalig, lokal |
| `kurs_sender.py` | Ruft USD-, GBP- und CNY-Wechselkurse von Yahoo Finance ab und sendet sie als Ereignisse an Azure Event Hubs. | lokal, während der Demo |
| `.github/workflows/neue_projekte.yml` | Erzeugt jeden Dienstag um 06:00 UTC drei neue Projekte und lädt sie in den Blob Storage. Manueller Start möglich. | GitHub Actions |
| `.env.example` | Vorlage für die lokale `.env`-Datei. | alle lokalen Skripte |

**Nicht in diesem Repository:** Die SQL-Objekte (Tabellen, Sichten, Prozeduren), die Stream-Analytics-Abfrage, die Data-Factory-Pipeline, die Logic App und das Power-BI-Dashboard sind in Azure konfiguriert. Ihr Quellcode liegt dem Projektbericht als Anhang bei.

---

## Voraussetzungen

- Python 3.12 (die GitHub Action verwendet diese Version)
- Python-Pakete: `pandas`, `openpyxl` (Excel-Eingabe), `azure-storage-blob` (Upload), `yfinance`, `azure-eventhub`, `python-dotenv` (Kurssender), `pymssql` (Kurs-Backfill)
- Ein Azure-Abonnement mit Blob Storage, Data Factory, Azure SQL-Datenbank, Event Hubs, Stream Analytics und Logic Apps
- Netzwerkverbindung für Yahoo Finance und Azure

```powershell
python -m pip install pandas openpyxl azure-storage-blob yfinance azure-eventhub python-dotenv pymssql
```

Die Befehle sind für PowerShell geschrieben. Unter Linux oder macOS gelten Schrägstriche in Pfaden, und Variablen werden mit `export` gesetzt.

---

## Konfiguration

Zugangsdaten gehören nie in Skripte oder in Git. Kopiere die Vorlage und trage die eigenen Werte ein:

```powershell
Copy-Item .env.example .env
```

| Variable | Beschreibung | Benötigt für |
| :--- | :--- | :--- |
| `EVENT_HUB_CONN_STR` | Verbindungszeichenfolge des Event Hubs | `kurs_sender.py` |
| `EVENT_HUB_NAME` | Name des Event Hubs, optional (Standard: `evh-kurse`) | `kurs_sender.py` |
| `SQL_SERVER`, `SQL_DATABASE`, `SQL_USER`, `SQL_PASSWORD` | Zugang zur Azure SQL-Datenbank | `historie_laden.py` |
| `STORAGE_CONN` | Verbindungszeichenfolge des Storage-Kontos | `generate_projekte.py --upload` (Umgebungsvariable) |

Die `.env`-Datei ist durch `.gitignore` ausgeschlossen. Für die GitHub Action wird die Verbindungszeichenfolge als Repository-Secret `STORAGE_CONN` hinterlegt.

---

## Nutzung

Alle Befehle werden im Repository-Ordner ausgeführt.

### 1. Projektdaten aus den Stammdaten initialisieren

```powershell
python generate_projekte.py start --excel Stammdaten.xlsx -o eingang
```

Erzeugt `eingang\stammdaten_start.csv`, `eingang\verteilung.json` und den lokalen Projektzähler `eingang\.zaehler.json`.

### 2. Neue Projekte generieren

```powershell
python generate_projekte.py neu -n 3 --verteilung verteilung.json -o eingang
```

Legt eine neue CSV-Datei in `eingang` an. `-n` bestimmt die Anzahl der Projekte (Standard: 3). Soll die Verteilung aus dem Initialisierungsschritt verwendet werden, gib `--verteilung eingang\verteilung.json` an. Weitere Optionen zeigt `python generate_projekte.py --help`.

### 3. In den Blob Storage hochladen

```powershell
$env:STORAGE_CONN = "<Storage-Verbindungszeichenfolge>"
python generate_projekte.py neu -n 3 --verteilung verteilung.json -o eingang --upload
```

Das Skript lädt die CSV in den Container `eingang` und speichert die Projektzähler im Container `steuerung` (Blob `zaehler.json`). Ohne `--upload` bleibt der Zähler lokal.

Der Workflow `neue_projekte.yml` führt diesen Schritt automatisch jeden Dienstag um 06:00 UTC aus und lässt sich zusätzlich manuell starten.

### 4. Kurshistorie laden (einmalig)

```powershell
python historie_laden.py
```

Schreibt die Tagesschlusskurse seit dem 01.01.2026 in `dbo.kursereignisse`.

### 5. Live-Kurse senden

```powershell
python kurs_sender.py
```

Der Sender holt zunächst initiale Kurse von Yahoo Finance. Ein Hintergrundprozess aktualisiert die Online-Kurse alle fünf Sekunden. Pro Sekunde wird ein Event-Hub-Batch mit je einem Ereignis für USD, GBP und CNY gesendet (3 × 86.400 = 259.200 Ereignisse pro Tag). Beenden mit `Strg+C`.

Für eine Live-Demonstration lässt sich ein simulierter Kurseinbruch des US-Dollars um 12 % ab Sekunde 25 einschalten, indem in `kurs_sender.py` der Parameter `enable_schock_test=True` gesetzt wird.

---

## Gesamtablauf einer Demo

1. Azure-Ressourcen anlegen: Blob Storage (Container `eingang`, `verarbeitet`, `steuerung`), Event Hubs (`evh-kurse`), Azure SQL-Datenbank (Serverless), Data Factory, Stream Analytics, Logic App. Die SQL-Firewall muss die eigene IP-Adresse und Azure-Dienste zulassen.
2. SQL-Objekte aus dem Projektbericht-Anhang einspielen (Tabellen, Sichten, Prozeduren).
3. Projektdaten initialisieren und hochladen (Schritte 1 und 3), danach `historie_laden.py` ausführen.
4. Die Data-Factory-Pipeline laden lassen. Sie ruft `batch.sp_batch_aktualisieren` auf, das Batch-Tabellen und Historie füllt.
5. Den Stream-Analytics-Job starten. Eingänge: Event Hub `kurse` und SQL-Referenzdaten `projekt_stand`. Ausgänge: `historische_projekt_status` und `alarm`.
6. `kurs_sender.py` starten. Im Dashboard ändern sich Ampeln und Kurse, bei einem Statuswechsel entsteht ein Alarm und die E-Mail geht raus.


## Kosten und Aufräumen

> [!WARNING]
> Um das Guthaben des Azure-for-Students-Abonnements zu schonen, nach jedem Test:
> 1. `kurs_sender.py` mit `Strg+C` beenden.
> 2. Den **Stream-Analytics-Job** im Azure Portal mit „Stop job" anhalten (Abrechnung pro laufender Stunde).
> 3. Die serverlose **SQL-Datenbank** pausiert nach einer Stunde ohne Aktivität automatisch. Die Logic App fragt die Datenbank regelmäßig ab und hält sie wach, deshalb die Logic App nach den Tests deaktivieren.

---

## Wie es weitergeht

Der Projektbericht beschreibt Anwendungsfall, Big-Data-Merkmale, Datenmodell, Berechnungslogik, Architektur, Umsetzung und Evaluation. Die Formeln stehen im Anhang (Formelsammlung).

Mögliche Weiterentwicklungen:

- Regeln und Schwellen (Teiler 1,20, Gewinnanteil 20 %, Reserve 25 %, Verzug ab 14 Tagen) in eine **Konfigurationstabelle** auslagern.
- Alarmversand direkt aus dem Stream über **Service Bus** statt über die Abfrage der Datenbank.
- **Rollen- und Zugriffskonzept** für Datenbank und Dienste, höhere Ausfallsicherheit der Datenbank.
- Warnschwellen mit **echten Projektdaten kalibrieren** und einen realistischeren Abbruchprozess abbilden.
- Auf dieser Basis **Empfehlungen zur Kurssicherung** ableiten.

