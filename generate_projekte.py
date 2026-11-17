"""Generator für Projekt-CSV-Dateien (Print Ludwig AG).

Spalten: projekt_id, kunde_id, waehrung, projekt_start, projekt_end,
         projektbudget_fw, zahlungsmodell, projekt_beschreibung

1) Einmalig lokal (liest die Excel, schreibt Startdatei + Verteilung.json):
     python generate_projekte.py start --excel Stammdaten.xlsx -o eingang [--upload]
2) Danach beliebig oft neue Projekte (braucht nur Verteilung.json, keine Excel):
     python generate_projekte.py neu -n 3 --Verteilung Verteilung.json -o eingang [--upload]

--upload lädt die Datei in den Storage-Container "eingang" (Umgebungsvariable STORAGE_CONN)
und legt den Zählerstand (IDs) im Container "steuerung" ab.
"""
import argparse, csv, json, math, os, random
from datetime import date, datetime, timedelta
from pathlib import Path

SPALTEN = ["projekt_id", "kunde_id", "waehrung", "projekt_start", "projekt_end",
           "projektbudget_fw", "zahlungsmodell", "projekt_beschreibung"]
LAENDER = {"China": ("CN", "CNY"), "USA": ("US", "USD"), "Vereinigtes Königreich": ("GB", "GBP")}
KURS_FW_PRO_EUR = {"CNY": 7.9, "USD": 1.10, "GBP": 0.85}   # nur zur Skalierung der Budgets (Annahme)
DAUER_TAGE = (91, 365)                  # wie in euren Daten
BUDGET_EUR_GRENZEN = (200_000, 30_000_000)
ZAHLUNGSMODELLE = ["A", "B", "C"]       # Annahme: gleich verteilt
BUDGET_RUNDUNG = 1000                   # neue Verträge: auf volle 1.000 FW gerundet
STATE_CONTAINER, STATE_BLOB = "steuerung", "zaehler.json"


# ---------- Azure-Hilfen (nur bei --upload) ----------
def container(name):
    from azure.storage.blob import BlobServiceClient
    conn = os.environ.get("STORAGE_CONN")
    if not conn:
        raise SystemExit("Umgebungsvariable STORAGE_CONN fehlt (Verbindungszeichenfolge des Storage-Kontos).")
    c = BlobServiceClient.from_connection_string(conn).get_container_client(name)
    try:
        c.create_container()
    except Exception:
        pass   # existiert schon
    return c


def lade_zaehler(a, standard):
    if a.upload:
        try:
            return json.loads(container(STATE_CONTAINER).download_blob(STATE_BLOB).readall())
        except Exception:
            return dict(standard)
    p = Path(a.o) / ".zaehler.json"
    return json.loads(p.read_text()) if p.exists() else dict(standard)


def speichere_zaehler(a, z):
    if a.upload:
        container(STATE_CONTAINER).upload_blob(STATE_BLOB, json.dumps(z), overwrite=True)
    else:
        (Path(a.o) / ".zaehler.json").write_text(json.dumps(z))


def schreibe(zeilen, pfad, a):
    pfad.parent.mkdir(parents=True, exist_ok=True)
    with open(pfad, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=SPALTEN, delimiter=";")
        w.writeheader(); w.writerows(zeilen)
    print(f"{len(zeilen)} Projekte -> {pfad}")
    if a.upload:
        with open(pfad, "rb") as f:
            container(a.container).upload_blob(pfad.name, f, overwrite=True)
        print(f"hochgeladen in Container '{a.container}'")


# ---------- Modus start ----------
def start(a):
    import pandas as pd
    rng = random.Random(a.seed)
    k = pd.read_excel(a.excel, "Kunden")
    k = k[k["Land"].isin(LAENDER)].dropna(subset=["Budget"])
    k = k[k["Budget"] > 0].copy()
    k["Währung"] = k["Währung"].replace({"RMB": "CNY"})
    hat_zm = "Zahlungsmodell" in k.columns
    zeilen, zaehler = [], {"projekt": 0}
    for r in k.itertuples():
        zaehler["projekt"] += 1
        zm = getattr(r, "Zahlungsmodell") if hat_zm else rng.choice(ZAHLUNGSMODELLE)
        zeilen.append({
            "projekt_id": f"P-{zaehler['projekt']:04d}", "kunde_id": r.Kunde_ID, "waehrung": r.Währung,
            "projekt_start": r.Startdatum.date().isoformat(), "projekt_end": r.Enddatum.date().isoformat(),
            "projektbudget_fw": round(r.Budget, 2), "zahlungsmodell": zm, "projekt_beschreibung": r.Projekt})
    # Verteilung für "neu" aus euren echten Daten
    k["eur"] = k["Budget"] / k["Währung"].map(KURS_FW_PRO_EUR)
    logs = k["eur"].apply(math.log)
    gew = {}
    for land, (pre, w) in LAENDER.items():
        n = int((k["Land"] == land).sum())
        hoechste = int(k[k["Land"] == land].Kunde_ID.str.extract(r"(\d+)")[0].astype(int).max())
        gew[pre] = {"waehrung": w, "anzahl": n}
        zaehler[pre] = hoechste
    ver = {"mu": float(logs.mean()), "sigma": float(logs.std()), "laender": gew,
           "beschreibungen": sorted(k["Projekt"].unique()), "zaehler": zaehler}
    out = Path(a.o); out.mkdir(parents=True, exist_ok=True)
    (out / "Verteilung.json").write_text(json.dumps(ver, ensure_ascii=False, indent=1))
    speichere_zaehler(a, zaehler)
    schreibe(zeilen, out / "stammdaten_start.csv", a)


# ---------- Modus neu ----------
def neu(a):
    rng = random.Random(a.seed)
    ver = json.loads(Path(a.Verteilung).read_text())
    z = lade_zaehler(a, ver["zaehler"])
    pres = list(ver["laender"]); gew = [ver["laender"][p]["anzahl"] for p in pres]
    von = date.fromisoformat(a.start_von) if a.start_von else date.today()
    zeilen = []
    for _ in range(a.n):
        pre = rng.choices(pres, weights=gew)[0]; w = ver["laender"][pre]["waehrung"]
        z[pre] += 1; z["projekt"] += 1
        eur = min(max(math.exp(rng.gauss(ver["mu"], ver["sigma"])), BUDGET_EUR_GRENZEN[0]), BUDGET_EUR_GRENZEN[1])
        budget = round(eur * KURS_FW_PRO_EUR[w] / BUDGET_RUNDUNG) * BUDGET_RUNDUNG
        s = von + timedelta(days=rng.randint(0, a.tage))
        e = s + timedelta(days=rng.randint(*DAUER_TAGE))
        zeilen.append({
            "projekt_id": f"P-{z['projekt']:04d}", "kunde_id": f"{pre}{z[pre]}", "waehrung": w,
            "projekt_start": s.isoformat(), "projekt_end": e.isoformat(), "projektbudget_fw": budget,
            "zahlungsmodell": rng.choice(ZAHLUNGSMODELLE),
            "projekt_beschreibung": rng.choice(ver["beschreibungen"])})
    schreibe(zeilen, Path(a.o) / f"projekte_{datetime.now():%Y%m%d_%H%M%S}.csv", a)
    speichere_zaehler(a, z)   # erst nach erfolgreichem Schreiben/Upload


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("modus", choices=["start", "neu"])
    ap.add_argument("--excel", help="nur für 'start'")
    ap.add_argument("--Verteilung", default="Verteilung.json", help="nur für 'neu'")
    ap.add_argument("-o", default="eingang")
    ap.add_argument("-n", type=int, default=3, help="neue Projekte pro Datei (Standard 3 pro Woche)")
    ap.add_argument("--seed", type=int, default=None)
    ap.add_argument("--start-von", default=None, help="frühestes Startdatum (JJJJ-MM-TT), Standard heute")
    ap.add_argument("--tage", type=int, default=90, help="Startdaten liegen in den nächsten X Tagen")
    ap.add_argument("--upload", action="store_true", help="in Storage hochladen (STORAGE_CONN)")
    ap.add_argument("--container", default="eingang")
    a = ap.parse_args()
    if a.modus == "start":
        if not a.excel: raise SystemExit("--excel fehlt")
        start(a)
    else:
        neu(a)
