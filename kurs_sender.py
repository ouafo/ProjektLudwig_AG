import json
import os
import threading
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd
import pymssql
import yfinance as yf
from azure.eventhub import EventData, EventHubProducerClient
from dotenv import load_dotenv

# Lädt Zugangsdaten sicher aus der lokalen .env-Datei im selben Ordner
load_dotenv(dotenv_path=Path(__file__).with_name(".env"), override=True)

# Event Hub Konfiguration
EVENT_HUB_CONN_STR = os.getenv("EVENT_HUB_CONN_STR")
EVENT_HUB_NAME = os.getenv("EVENT_HUB_NAME", "evh-kurse")

# Azure SQL Konfiguration
SQL_SERVER = os.getenv("SQL_SERVER")
SQL_DATABASE = os.getenv("SQL_DATABASE")
SQL_USER = os.getenv("SQL_USER")
SQL_PASSWORD = os.getenv("SQL_PASSWORD")

# Yahoo-Ticker (liefern FW pro 1 EUR -> wir rechnen 1 / Kurs = EUR pro 1 FW)
TICKER_MAP = {
    "USD": "EURUSD=X",
    "GBP": "EURGBP=X",
    "CNY": "EURCNY=X",
}

FALLBACK_RATES = {
    "USD": 0.909091,
    "GBP": 1.176471,
    "CNY": 0.126582,
}

BERLIN_TZ = ZoneInfo("Europe/Berlin")
HISTORIE_START = date(2026, 1, 1)

rates_lock = threading.Lock()
market_state = {
    "initial_kurs": {},
    "letzte_tag_wechselkurs": {},
    "live_wechselkurs": {},
    "online_ok": False,
}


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
    """Schließt Cursor und Verbindung fehlerfrei, auch wenn die Verbindung bereits tot ist."""
    for obj in (sql_cursor, sql_conn):
        if obj is not None:
            try:
                obj.close()
            except Exception:
                pass


def fetch_historical_daily_rates(start_date: date, end_date_inclusive: date) -> pd.DataFrame:
    """
    Lädt tägliche Schlusskurse (1 Kurs pro Tag) von start_date bis end_date_inclusive
    über Yahoo Finance, rechnet sie in EUR pro 1 FW um und füllt Wochenenden/Feiertage
    mit dem letzten bekannten Handelstag auf.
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
    close_df = raw_data["Close"]

    full_calendar = pd.date_range(start=start_date, end=end_date_inclusive, freq="D")
    daily_eur_per_fc = pd.DataFrame(index=full_calendar)

    for curr, ticker in TICKER_MAP.items():
        series = close_df[ticker].dropna()
        series.index = pd.to_datetime(series.index).tz_localize(None).normalize()
        aligned = series.reindex(full_calendar).ffill().bfill()
        daily_eur_per_fc[curr] = (1.0 / aligned).round(6)

    return daily_eur_per_fc


def load_history_into_sql(
    sql_conn, sql_cursor, insert_sql: str
) -> tuple[object, object, dict[str, float], dict[str, float]]:
    """
    Phase 1: Schreibt vom 01.01.2026 bis gestern genau 1 Tageskurs pro Währung
    in Paketen (Chunks) in dbo.kursereignisse, damit kein Timeout entsteht.
    """
    today_berlin = datetime.now(BERLIN_TZ).date()
    yesterday_berlin = today_berlin - timedelta(days=1)

    if yesterday_berlin < HISTORIE_START:
        return sql_conn, sql_cursor, FALLBACK_RATES.copy(), FALLBACK_RATES.copy()

    hist_df = fetch_historical_daily_rates(HISTORIE_START, yesterday_berlin)

    first_day_rates = {curr: float(hist_df.iloc[0][curr]) for curr in ["USD", "GBP", "CNY"]}
    prev_rates = first_day_rates.copy()

    sql_rows = []
    for day_ts, row in hist_df.iterrows():
        zeitpunkt_sql = datetime(day_ts.year, day_ts.month, day_ts.day, 22, 0, 0)

        for curr in ["USD", "GBP", "CNY"]:
            day_close = float(row[curr])
            sql_rows.append((
                curr,
                "EUR",
                first_day_rates[curr],
                prev_rates[curr],
                zeitpunkt_sql,
                day_close,
            ))
            prev_rates[curr] = day_close

    # In Paketen à 150 Zeilen einfügen (stabiler für Azure SQL)
    chunk_size = 150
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

    print(f"Historie gespeichert: {len(hist_df)} Tage ({len(sql_rows)} Zeilen) in dbo.kursereignisse eingefügt.\n")

    last_day_rates = {curr: float(hist_df.iloc[-1][curr]) for curr in ["USD", "GBP", "CNY"]}
    return sql_conn, sql_cursor, first_day_rates, last_day_rates


def fetch_live_intraday_rates() -> dict[str, float] | None:
    """Holt den aktuellen Live-Kurs (1-Minuten-Kerze) von Yahoo Finance."""
    try:
        intraday_data = yf.download(
            tickers=" ".join(TICKER_MAP.values()),
            period="1d",
            interval="1m",
            progress=False,
        )
        close = intraday_data["Close"]
        live_rates = {}
        for curr, ticker in TICKER_MAP.items():
            raw_val = float(close[ticker].dropna().iloc[-1])
            live_rates[curr] = round(1.0 / raw_val, 6)
        return live_rates
    except Exception as exc:
        print(f"[Warnung] Live-Abruf fehlgeschlagen ({exc}). Nutze letzten Kurs.")
        return None


def background_live_updater(refresh_interval_sec: int = 5) -> None:
    """Aktualisiert die Live-Kurse alle 5 Sekunden im Hintergrund."""
    while True:
        time.sleep(refresh_interval_sec)
        live_rates = fetch_live_intraday_rates()
        if live_rates is not None:
            with rates_lock:
                market_state["live_wechselkurs"] = live_rates
                market_state["online_ok"] = True


def run_kurs_sender(enable_schock_test: bool = False, schock_ab_sekunde: int = 25) -> None:
    if not EVENT_HUB_CONN_STR:
        raise ValueError("EVENT_HUB_CONN_STR fehlt in der .env-Datei!")

    print(f"Verbinde mit Azure SQL-Datenbank '{SQL_DATABASE}'...")
    sql_conn = connect_azure_sql()
    sql_cursor = sql_conn.cursor()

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
        # PHASE 1: Historische Tageskurse vom 01.01.2026 bis gestern einmalig laden
        sql_conn, sql_cursor, first_day_rates, yesterday_rates = load_history_into_sql(
            sql_conn, sql_cursor, insert_sql
        )

        initial_live = fetch_live_intraday_rates() or yesterday_rates.copy()

        with rates_lock:
            market_state["initial_kurs"] = first_day_rates
            market_state["letzte_tag_wechselkurs"] = yesterday_rates
            market_state["live_wechselkurs"] = initial_live
            market_state["online_ok"] = True

        updater_thread = threading.Thread(target=background_live_updater, args=(5,), daemon=True)
        updater_thread.start()

        # PHASE 2: Sekündliches Live-Streaming in Event Hub + SQL-DB ab jetzt
        producer = EventHubProducerClient.from_connection_string(
            conn_str=EVENT_HUB_CONN_STR,
            eventhub_name=EVENT_HUB_NAME,
        )

        print(f"Starte Phase 2: Sekündliches Live-Streaming an '{EVENT_HUB_NAME}' & '{SQL_DATABASE}' (Stoppen mit Strg+C)...\n")
        sekunden_zaehler = 0

        with producer:
            while True:
                loop_start = time.monotonic()
                sekunden_zaehler += 1

                now_berlin = datetime.now(BERLIN_TZ)
                zeitpunkt_iso = now_berlin.isoformat(timespec="seconds")
                zeitpunkt_sql = now_berlin.replace(tzinfo=None, microsecond=0)

                with rates_lock:
                    init_snapshot = market_state["initial_kurs"].copy()
                    prev_snapshot = market_state["letzte_tag_wechselkurs"].copy()
                    live_snapshot = market_state["live_wechselkurs"].copy()
                    status_tag = "ONLINE" if market_state["online_ok"] else "FALLBACK"

                if enable_schock_test and sekunden_zaehler >= schock_ab_sekunde:
                    live_snapshot["USD"] = round(init_snapshot["USD"] * 0.88, 6)

                event_batch = producer.create_batch()
                sql_rows = []
                ausgabe_teile = []

                for curr in ["USD", "GBP", "CNY"]:
                    payload = {
                        "waehrung": curr,
                        "waehrung_eur": "EUR",
                        "initial_kurs": init_snapshot[curr],
                        "letzte_tag_wechselkurs": prev_snapshot[curr],
                        "zeitpunkt": zeitpunkt_iso,
                        "live_wechselkurs": live_snapshot[curr],
                    }
                    event_batch.add(EventData(json.dumps(payload)))

                    sql_rows.append((
                        curr,
                        "EUR",
                        init_snapshot[curr],
                        prev_snapshot[curr],
                        zeitpunkt_sql,
                        live_snapshot[curr],
                    ))
                    ausgabe_teile.append(f"{curr}={live_snapshot[curr]:.6f}")

                producer.send_batch(event_batch)

                # In Azure SQL schreiben – mit automatischem Reconnect bei Verbindungsabbruch
                try:
                    sql_cursor.executemany(insert_sql, sql_rows)
                    sql_conn.commit()
                    db_status = "DB OK"
                except Exception as db_exc:
                    print(f"[SQL-Reconnect] Verbindung unterbrochen ({db_exc}) – verbinde neu...")
                    safe_close_sql(sql_conn, sql_cursor)
                    try:
                        sql_conn = connect_azure_sql()
                        sql_cursor = sql_conn.cursor()
                        sql_cursor.executemany(insert_sql, sql_rows)
                        sql_conn.commit()
                        db_status = "DB OK (Reconnected)"
                    except Exception as retry_exc:
                        db_status = f"DB FEHLER: {retry_exc}"

                print(f"[{zeitpunkt_iso}] [{status_tag}] [{db_status}] " + " | ".join(ausgabe_teile))

                elapsed = time.monotonic() - loop_start
                time.sleep(max(0.0, 1.0 - elapsed))
    finally:
        safe_close_sql(sql_conn, sql_cursor)
        print("SQL-Verbindung sauber geschlossen.")


if __name__ == "__main__":
    run_kurs_sender(enable_schock_test=False)