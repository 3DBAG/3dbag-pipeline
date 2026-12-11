"""Stream the relevant fields from the archived November 2023 EP-Online CSV."""

import csv
import sys
from pathlib import Path

path = Path(sys.argv[1])
municipalities = tuple(sys.argv[2:])
fields = (
    "Pand_bagpandid",
    "Pand_bagverblijfsobjectid",
    "Pand_gebouwklasse",
    "Pand_gebouwtype",
    "Pand_registratiedatum",
    "Meting_geldig_tot",
)

with path.open(encoding="utf-8-sig", newline="") as source:
    rows = csv.reader(source, delimiter=";")
    header = next(rows)
    indices = [header.index(field) for field in fields]
    pand_position, vbo_position = indices[:2]
    output = csv.writer(sys.stdout)
    output.writerow(fields)
    for row in rows:
        if row[pand_position].startswith(municipalities) or row[
            vbo_position
        ].startswith(municipalities):
            output.writerow([row[index] for index in indices])
