import json
import os
import threading
import time
from datetime import datetime
from zoneinfo import ZoneInfo

import yfinance as yf
from azure.eventhub import EventData, EventHubProducerClient
from dotenv import load_dotenv

# Lädt Zugangsdaten sicher aus der lokalen .env-Datei (niemals hartcodieren!)
from pathlib import Path
from dotenv import load_dotenv

load_dotenv(dotenv_path=Path(__file__).with_name(".env"), override=True)

CONNECTION_STR = os.getenv("EVENT_HUB_CONN_STR")
EVENT_HUB_NAME = os.getenv("EVENT_HUB_NAME", "evh-kurse")

# Yahoo-Ticker (liefern FW pro 1 EUR -> wir rechnen 1 / Kurs = EUR pro 1 FW)
TICKER_MAP = {
    "USD": "EURUSD=X",
    "GBP": "EURGBP=X",
    "CNY": "EURCNY=X",
}

# Fallback-Werte (EUR pro 1 Fremdwährung), falls Yahoo kurzzeitig nicht erreichbar ist
FALLBACK_RATES = {
    "USD": 0.909091,
    "GBP": 1.176471,
    "CNY": 0.126582,
}

BERLIN_TZ = ZoneInfo("Europe/Berlin")

# Thread-sicherer Speicher für die aktuellen Online-Kurse
rates_lock = threading.Lock()
market_state = {
    "initial_kurs": {},
    "letzte_tag_wechselkurs": {},
    "live_wechselkurs": {},
    "online_ok": False,
}


def fetch_yahoo_snapshot() -> tuple[dict[str, float], dict[str, float]] | None:
    """
    Holt echte Online-Kurse von Yahoo Finance:
    - live_rates: aktueller Live-Kurs (EUR pro 1 Fremdwährung)
    - prev_day_rates: Schlusskurs des letzten Handelstages (EUR pro 1 Fremdwährung)
    """
    try:
        daily_data = yf.download(
            tickers=" ".join(TICKER_MAP.values()),
            period="5d",
            interval="1d",
            progress=False,
        )
        intraday_data = yf.download(
            tickers=" ".join(TICKER_MAP.values()),
            period="1d",
            interval="1m",
            progress=False,
        )

        prev_day_rates: dict[str, float] = {}
        live_rates: dict[str, float] = {}

        for curr, ticker in TICKER_MAP.items():
            daily_series = daily_data["Close"][ticker].dropna()
            intra_series = intraday_data["Close"][ticker].dropna()

            # Vorletzter Tageswert = Schlusskurs des letzten abgeschlossenen Handelstages
            prev_raw = (
                float(daily_series.iloc[-2])
                if len(daily_series) >= 2
                else float(daily_series.iloc[-1])
            )
            live_raw = (
                float(intra_series.iloc[-1])
                if len(intra_series) >= 1
                else float(daily_series.iloc[-1])
            )

            # Umrechnung in Projekt-Konvention: EUR pro 1 Fremdwährung
            prev_day_rates[curr] = round(1.0 / prev_raw, 6)
            live_rates[curr] = round(1.0 / live_raw, 6)

        return live_rates, prev_day_rates
    except Exception as exc:
        print(f"[Warnung] Yahoo-Abruf fehlgeschlagen ({exc}). Nutze letzte bekannte Kurse.")
        return None


def background_yahoo_updater(refresh_interval_sec: int = 5) -> None:
    """Aktualisiert die Online-Kurse alle 5 Sekunden im Hintergrund."""
    while True:
        time.sleep(refresh_interval_sec)
        result = fetch_yahoo_snapshot()
        if result is not None:
            live_rates, prev_day_rates = result
            with rates_lock:
                market_state["live_wechselkurs"] = live_rates
                market_state["letzte_tag_wechselkurs"] = prev_day_rates
                market_state["online_ok"] = True


def run_kurs_sender(enable_schock_test: bool = True, schock_ab_sekunde: int = 25) -> None:
    if not CONNECTION_STR:
        raise ValueError(
            "EVENT_HUB_CONN_STR fehlt! Bitte in der .env-Datei oder als Umgebungsvariable setzen."
        )

    print("Initialisiere Online-Wechselkurse von Yahoo Finance...")
    initial_fetch = fetch_yahoo_snapshot()

    with rates_lock:
        if initial_fetch is not None:
            live_rates, prev_day_rates = initial_fetch
            market_state["initial_kurs"] = live_rates.copy()
            market_state["letzte_tag_wechselkurs"] = prev_day_rates.copy()
            market_state["live_wechselkurs"] = live_rates.copy()
            market_state["online_ok"] = True
        else:
            market_state["initial_kurs"] = FALLBACK_RATES.copy()
            market_state["letzte_tag_wechselkurs"] = FALLBACK_RATES.copy()
            market_state["live_wechselkurs"] = FALLBACK_RATES.copy()
            market_state["online_ok"] = False

    # Hintergrund-Updater starten, damit der 1-Sekunden-Takt nicht blockiert wird
    updater_thread = threading.Thread(
        target=background_yahoo_updater,
        args=(5,),
        daemon=True,
    )
    updater_thread.start()

    producer = EventHubProducerClient.from_connection_string(
        conn_str=CONNECTION_STR,
        eventhub_name=EVENT_HUB_NAME,
    )

    print(f"Verbunden mit Azure Event Hub '{EVENT_HUB_NAME}'.")
    print("Sende jede Sekunde Live-Kurse (Tabelle 2: kursereignisse). Stoppen mit Strg+C.\n")

    sekunden_zaehler = 0

    with producer:
        while True:
            loop_start = time.monotonic()
            sekunden_zaehler += 1

            # Berliner Zeitstempel (Europe/Berlin)
            zeitpunkt_berlin = datetime.now(BERLIN_TZ).isoformat(timespec="seconds")

            with rates_lock:
                init_snapshot = market_state["initial_kurs"].copy()
                prev_snapshot = market_state["letzte_tag_wechselkurs"].copy()
                live_snapshot = market_state["live_wechselkurs"].copy()
                status_tag = "ONLINE" if market_state["online_ok"] else "FALLBACK"

            # Optionaler Schock-Test für Live-Demo (USD fällt um 12 %)
            if enable_schock_test and sekunden_zaehler >= schock_ab_sekunde:
                live_snapshot["USD"] = round(init_snapshot["USD"] * 0.88, 6)

            event_batch = producer.create_batch()
            ausgabe_teile = []

            for curr in ["USD", "GBP", "CNY"]:
                # Verbindliches Schema gemäß Tabelle 2 (kursereignisse)
                payload = {
                    "waehrung": curr,
                    "waehrung_eur": "EUR",
                    "initial_kurs": init_snapshot[curr],
                    "letzte_tag_wechselkurs": prev_snapshot[curr],
                    "zeitpunkt": zeitpunkt_berlin,
                    "live_wechselkurs": live_snapshot[curr],
                }
                event_batch.add(EventData(json.dumps(payload)))
                ausgabe_teile.append(
                    f"{curr}: Live={payload['live_wechselkurs']:.6f} "
                    f"(Vortag={payload['letzte_tag_wechselkurs']:.6f}, Init={payload['initial_kurs']:.6f})"
                )

            producer.send_batch(event_batch)
            print(f"[{zeitpunkt_berlin}] [{status_tag}] " + " | ".join(ausgabe_teile))

            # Exakter 1-Sekunden-Takt
            elapsed = time.monotonic() - loop_start
            time.sleep(max(0.0, 1.0 - elapsed))


if __name__ == "__main__":
    # Für die Live-Demo mit simuliertem Kurseinbruch: enable_schock_test=True setzen
    run_kurs_sender(enable_schock_test=False)