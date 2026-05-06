"""Generate a synthetic Online-Retail-II-flavoured CSV for the sample/ folder.

Reproducible with SEED. Columns mirror the real Online Retail II Kaggle dataset:
InvoiceNo, StockCode, Description, Quantity, InvoiceDate, UnitPrice, CustomerID, Country.

Includes a few cancelled invoices (InvoiceNo prefixed 'C'), a few rows with
zero unit_price and negative quantity (which Silver will filter out), and a
spread of countries to demonstrate the region enrichment.
"""

from __future__ import annotations

import csv
import random
from datetime import date, timedelta
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
OUT = REPO_ROOT / "data" / "sample" / "online_retail_sample.csv"
SEED = 42

N_INVOICES = 200
PRODUCTS = [
    ("85123A", "WHITE HANGING HEART T-LIGHT HOLDER", 2.55),
    ("47566", "PARTY BUNTING", 4.95),
    ("84879", "ASSORTED COLOUR BIRD ORNAMENT", 1.69),
    ("85099B", "JUMBO BAG RED RETROSPOT", 2.10),
    ("21212", "PACK OF 72 RETROSPOT CAKE CASES", 0.55),
    ("22086", "PAPER CHAIN KIT 50'S CHRISTMAS", 2.95),
    ("21931", "JUMBO STORAGE BAG SUKI", 2.10),
    ("85123A2", "RED HANGING HEART T-LIGHT HOLDER", 2.55),
    ("82482", "WOODEN PICTURE FRAME WHITE FINISH", 2.75),
    ("23298", "SPOTTY BUNTING", 4.95),
]
COUNTRIES = [
    "United Kingdom",
    "France",
    "Germany",
    "Spain",
    "Italy",
    "Belgium",
    "Netherlands",
    "Portugal",
    "Switzerland",
    "Sweden",
    "EIRE",
    "USA",
    "Australia",
]


def main() -> None:
    rng = random.Random(SEED)
    OUT.parent.mkdir(parents=True, exist_ok=True)

    rows: list[tuple[str, str, str, int, str, float, str, str]] = []
    base = date(2024, 1, 1)

    for inv_n in range(1, N_INVOICES + 1):
        is_cancel = rng.random() < 0.04
        invoice_id = f"{'C' if is_cancel else ''}{500000 + inv_n}"
        d = base + timedelta(days=rng.randint(0, 270))
        ts = f"{d.isoformat()} {rng.randint(8, 19):02d}:{rng.randint(0, 59):02d}:00"
        country = rng.choice(COUNTRIES)
        customer_id = rng.randint(12000, 12500) if not is_cancel or rng.random() < 0.5 else ""

        n_lines = rng.choices([1, 2, 3, 5, 8], weights=[15, 30, 30, 15, 10])[0]
        for _ in range(n_lines):
            stock_code, desc, base_price = rng.choice(PRODUCTS)
            qty = rng.randint(1, 12)
            if is_cancel:
                qty = -qty
            # 1% rows have a zero unit price (free samples) — silver should drop these
            unit_price = (
                0.0 if rng.random() < 0.01 else round(base_price * rng.uniform(0.85, 1.15), 2)
            )
            rows.append(
                (invoice_id, stock_code, desc, qty, ts, unit_price, str(customer_id), country)
            )

    with OUT.open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(
            [
                "InvoiceNo",
                "StockCode",
                "Description",
                "Quantity",
                "InvoiceDate",
                "UnitPrice",
                "CustomerID",
                "Country",
            ]
        )
        w.writerows(rows)

    print(f"Wrote {len(rows)} line items across {N_INVOICES} invoices to {OUT}")


if __name__ == "__main__":
    main()
