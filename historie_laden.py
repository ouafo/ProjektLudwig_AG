import os
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd
import pymssql
import yfinance as yf
from dotenv import load_dotenv

# Zugangsdaten sicher aus der lokalen .env-Datei im selben Ordner laden
load_dotenv(dotenv_path=Path(__file__).with_name(".env"), override=True)

SQL_SERVER = os.getenv("SQL_SERVER")
SQL_DATABASE = os.getenv("SQL_DATABASE")
SQL_USER = os.getenv("SQL_USER")
SQL_PASSWORD = os.getenv("SQL_PASSWORD")

# Yahoo-Ticker (liefern Fremdwährung pro 1 EUR -> Umrechnung 1 / Kurs = EUR pro 1 FW)
TICKER_MAP = {
    "USD": "EURUSD=X",
    "GBP": "EURGBP=X",
    "CNY": "EURCNY=X",
}

BERLIN_TZ = ZoneInfo("Europe/Berlin")
HISTORIE_START = date(2026, 1, 1)


def connect_azure_sql(max_retries: int = 3):
    """
    Baut die Verbindung zur Azure SQL-Datenbank auf.
    Großzügige Timeouts (60s), falls Azure SQL Serverless erst aus dem Pause-Modus aufwacht.
    """
    if not all([SQL_SERVER, SQL_DATABASE, SQL_USER, SQL_PASSWORD]):
        raise ValueError(
            "SQL-Zugangsdaten fehlen in der .env-Datei (SQL_SERVER, SQL_DATABASE, SQL_USER, SQL_PASSWORD)!"
        )

    last_err = None
    for attempt in range(1, max_retries + 1):
        try:
            return pymssql.connect(
                server=SQL_SERVER,
                user=SQL_USER,
                password=SQL_PASSWORD,
                database=SQL_DATABASE,
                timeout=30,
                login_timeout=60,
                autocommit=False,
            )
        except Exception as exc:
            last_err = exc
            print(f"[SQL-Verbindung] Versuch {attempt}/{max_retries} fehlgeschlagen ({exc}). Warte 3s...")
            time.sleep(3)
    raise ConnectionError(f"Konnte nach {max_retries} Versuchen keine SQL-Verbindung aufbauen: {last_err}")


def safe_close_sql(sql_conn, sql_cursor) -> None:
    """Schließt Cursor und Verbindung fehlerfrei."""
    for obj in (sql_cursor, sql_conn):
        if obj is not None:
            try:
                obj.close()
            except Exception:
                pass


def fetch_historical_daily_rates(start_date: date, end_date_inclusive: date) -> pd.DataFrame:
    """
    Lädt tägliche Schlusskurse (1 Kurs pro Tag) von start_date bis end_date_inclusive
    über Yahoo Finance, rechnet sie in EUR pro 1 Fremdwährung um (1 / Kurs) und
    füllt Wochenenden sowie Feiertage mit dem letzten bekannten Handelstag auf.
    """
    print(f"Lade historische Tageskurse von {start_date} bis {end_date_inclusive} (Yahoo Finance)...")
    fetch_end = end_date_inclusive + timedelta(days=1)

    raw_data = yf.download(
        tickers=" ".join(TICKER_MAP.values()),
        start=start_date.isoformat(),
        end=fetch_end.isoformat(),
        interval="1d",
        progress=False,
    )

    if raw_data is None or raw_data.empty:
        raise RuntimeError("Yahoo Finance hat keine historischen Kursdaten zurückgegeben.")

    close_df = raw_data["Close"]

    # Lückenloser Kalender vom 01.01.2026 bis gestern (inkl. Wochenenden & Feiertagen)
    full_calendar = pd.date_range(start=start_date, end=end_date_inclusive, freq="D")
    daily_eur_per_fc = pd.DataFrame(index=full_calendar)

    for curr, ticker in TICKER_MAP.items():
        series = close_df[ticker].dropna()
        series.index = pd.to_datetime(series.index).tz_localize(None).normalize()
        series = series[~series.index.duplicated(keep="last")]
        aligned = series.reindex(full_calendar).ffill().bfill()
        # Projekt-Konvention: EUR pro 1 Fremdwährung
        daily_eur_per_fc[curr] = (1.0 / aligned).round(6)

    return daily_eur_per_fc


def get_existing_entries(sql_cursor, start_date: date, end_date_inclusive: date) -> set[tuple[str, date]]:
    """
    Prüft, welche (Währung, Datum)-Kombinationen bereits in dbo.kursereignisse vorhanden sind,
    damit das Skript auch bei erneuter Ausführung in 1, 5, 7 oder 10 Jahren keine Duplikate erzeugt.
    """
    query = """
        SELECT DISTINCT waehrung, CAST(zeitpunkt AS DATE) AS kurs_datum
        FROM dbo.kursereignisse
        WHERE zeitpunkt >= %s AND zeitpunkt < %s
    """
    start_dt = datetime(start_date.year, start_date.month, start_date.day, 0, 0, 0)
    end_excl = end_date_inclusive + timedelta(days=1)
    end_dt = datetime(end_excl.year, end_excl.month, end_excl.day, 0, 0, 0)

    sql_cursor.execute(query, (start_dt, end_dt))
    existing = set()
    for row in sql_cursor.fetchall():
        waehrung_val = str(row[0]).strip().upper()
        datum_val = (
            row[1]
            if isinstance(row[1], date) and not isinstance(row[1], datetime)
            else pd.to_datetime(row[1]).date()
        )
        existing.add((waehrung_val, datum_val))
    return existing


def run_historie_laden() -> None:
    # Dynamisches Enddatum = immer "gestern" (Berliner Zeit), egal in welchem Jahr das Skript läuft
    today_berlin = datetime.now(BERLIN_TZ).date()
    yesterday_berlin = today_berlin - timedelta(days=1)

    if yesterday_berlin < HISTORIE_START:
        print(f"Das Zieldatum ({yesterday_berlin}) liegt vor dem Startdatum ({HISTORIE_START}). Nichts zu tun.")
        return

    print(f"=== Historischer Kurs-Import (01.01.2026 bis gestern: {yesterday_berlin}) ===")

    # 1. Tageskurse von Yahoo Finance abrufen
    hist_df = fetch_historical_daily_rates(HISTORIE_START, yesterday_berlin)

    # 2. Mit Azure SQL-Datenbank verbinden
    print(f"Verbinde mit Azure SQL-Datenbank '{SQL_DATABASE}' auf '{SQL_SERVER}'...")
    sql_conn = connect_azure_sql()
    sql_cursor = sql_conn.cursor()

    # Falls die Spalte in eurer DB 'waerhung' statt 'waehrung' heißt, hier anpassen:
    insert_sql = """
        INSERT INTO dbo.kursereignisse (
            waehrung,
            waehrung_eur,
            initial_kurs,
            letzte_tag_wechselkurs,
            zeitpunkt,
            live_wechselkurs
        )
        VALUES (%s, %s, %s, %s, %s, %s)
    """

    try:
        # Bereits gespeicherte Tage ermitteln (Duplikatschutz für spätere Ausführungen)
        existing_entries = get_existing_entries(sql_cursor, HISTORIE_START, yesterday_berlin)

        first_day_rates = {curr: float(hist_df.iloc[0][curr]) for curr in ["USD", "GBP", "CNY"]}
        prev_rates = first_day_rates.copy()

        sql_rows = []
        for day_ts, row in hist_df.iterrows():
            current_day = day_ts.date()
            # Tagesschluss-Zeitstempel auf 22:00:00 Berliner Zeit setzen
            zeitpunkt_sql = datetime(current_day.year, current_day.month, current_day.day, 22, 0, 0)

            for curr in ["USD", "GBP", "CNY"]:
                day_close = float(row[curr])
                if (curr, current_day) not in existing_entries:
                    sql_rows.append((
                        curr,
                        "EUR",
                        first_day_rates[curr],
                        prev_rates[curr],
                        zeitpunkt_sql,
                        day_close,
                    ))
                prev_rates[curr] = day_close

        if not sql_rows:
            print(
                f"Alle {len(hist_df)} Tage (01.01.2026 bis {yesterday_berlin}) sind bereits "
                "vollständig in dbo.kursereignisse vorhanden. Keine neuen Zeilen eingefügt."
            )
            return

        # 3. Fehlende Zeilen in Paketen (Chunks à 150 Zeilen) stabil in Azure SQL einfügen
        chunk_size = 150
        inserted_total = 0
        for i in range(0, len(sql_rows), chunk_size):
            chunk = sql_rows[i : i + chunk_size]
            try:
                sql_cursor.executemany(insert_sql, chunk)
                sql_conn.commit()
            except Exception:
                safe_close_sql(sql_conn, sql_cursor)
                sql_conn = connect_azure_sql()
                sql_cursor = sql_conn.cursor()
                sql_cursor.executemany(insert_sql, chunk)
                sql_conn.commit()
            inserted_total += len(chunk)
            print(f"Fortschritt: {inserted_total}/{len(sql_rows)} Zeilen gespeichert...")

        print(
            f"\nFertig! {inserted_total} neue historische Zeilen "
            f"(Zeitraum 01.01.2026 bis {yesterday_berlin}) erfolgreich in dbo.kursereignisse gespeichert."
        )
    finally:
        safe_close_sql(sql_conn, sql_cursor)
        print("SQL-Verbindung sauber geschlossen.")


if __name__ == "__main__":
    run_historie_laden()