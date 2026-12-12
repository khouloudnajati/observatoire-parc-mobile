"""Télécharge la ressource officielle ou lit la copie fournie."""
import argparse
from pathlib import Path
from urllib.request import urlopen
from io import BytesIO

from openpyxl import load_workbook

ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data" / "Parc_Telephonie_Mobile.xlsx"
FICHE = "https://data.gov.ma/data/dataset/parc-de-la-telephonie-mobile-2006-2022"
URL = ("https://www.data.gov.ma/data/dataset/94969b16-8818-4ec9-b9a2-1d0f4ba2258c"
       "/resource/1a01bf38-4ee6-40f9-bdbe-362021490a7f/download/parc_telephonie_mobile.xlsx")
COLS = dict(zip("ABCDEFGHIJKLMN", [
    "post_iam", "post_medi", "post_wana", "post", "pre_iam", "pre_medi",
    "pre_wana", "pre", "iam", "medi", "wana", "total", "penetration", "population",
]))


def lire_xlsx(source=DATA):
    workbook = load_workbook(source, data_only=True, read_only=True)
    try:
        rows = iter(workbook.active.values)
        for header in rows:
            if set(COLS).issubset(header):
                break
        else:
            raise ValueError("En-tête A à N introuvable")
        positions = {COLS[code]: header.index(code) for code in COLS}
        records = [
            {"periode": str(row[0]), **{
                name: None if row[index] is None else str(row[index])
                for name, index in positions.items()
            }} for row in rows if row[0] is not None
        ]
        if not records:
            raise ValueError("Le classeur ne contient aucune observation")
        return records
    finally:
        workbook.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--telecharger", action="store_true")
    args = parser.parse_args()
    if args.telecharger:
        with urlopen(URL, timeout=40) as response:
            content = response.read()
        lire_xlsx(BytesIO(content))
        DATA.parent.mkdir(parents=True, exist_ok=True)
        temporary = DATA.with_suffix(".tmp")
        temporary.write_bytes(content)
        temporary.replace(DATA)
    print(f"{len(lire_xlsx())} lignes collectées depuis {DATA.name}")
