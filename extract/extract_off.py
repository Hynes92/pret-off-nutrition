"""
Extract Script for openfoodfacts.
Source: https://static.openfoodfacts.org/data/en.openfoodfacts.org.products.csv.gz
"""

from pathlib import Path

import pandas as pd

SOURCE = Path("data/en.openfoodfacts.org.products.csv")
OUT_DIR = Path("data/parquet")
CHUNK_SIZE = 250_000

# Only pulling in columns relevant to Nutri-Score for nutritional analysis.

COLUMNS = [
    "code",
    "product_name",
    "brands",
    "categories_en",
    "countries_en",
    "quantity",
    "serving_size",
    # scores
    "nutriscore_score",
    "nutriscore_grade",
    "nova_group",
    # macronutrients
    "energy-kcal_100g",
    "energy_100g",
    "fat_100g",
    "saturated-fat_100g",
    "carbohydrates_100g",
    "sugars_100g",
    "fiber_100g",
    "proteins_100g",
    "salt_100g",
    "sodium_100g",
    # composition
    "additives_n",
    "ingredients_text",
    "allergens",
    "labels_en",

    "created_t",
    "last_modified_t",
]


# Limiting countries to where Pret currently has stores.
TARGET_COUNTRIES = ("United Kingdom", "France")

# Limiting categories to Prets food offerings.
TARGET_CATEGORIES = (
    "sandwich",
    "wrap",
    "salad",
    "soup",
    "bread",
    "baguette",
    "coffee",
    "yogurt",
    "smoothie",
    "juice",
)


def main() -> None:
    if not SOURCE.exists():
        raise FileNotFoundError(f"Source file not found: {SOURCE.resolve()}")

    OUT_DIR.mkdir(parents=True, exist_ok=True)

    country_pattern = "|".join(TARGET_COUNTRIES)
    category_pattern = "|".join(TARGET_CATEGORIES)

    reader = pd.read_csv(
        SOURCE,
        sep="\t",
        usecols=COLUMNS,
        chunksize=CHUNK_SIZE,
        dtype=str,
        encoding="utf-8",
        on_bad_lines="warn",
        low_memory=False,
    )

    rows_read = 0
    rows_kept = 0

    for i, chunk in enumerate(reader):
        rows_read += len(chunk)

        in_market = (
            chunk["countries_en"].fillna("")
            .str.contains(country_pattern, case=False, regex=True)
        )
        in_category = (
            chunk["categories_en"].fillna("")
            .str.contains(category_pattern, case=False, regex=True)
        )
        has_nutriscore = chunk["nutriscore_grade"].notna()

        filtered = chunk[in_market & in_category & has_nutriscore]

        if not filtered.empty:
            # Snowflake requires quoted identifiers for hyphenated names;
            # normalise at the boundary so downstream SQL stays readable.
            filtered = filtered.rename(columns=lambda c: c.replace("-", "_"))
            filtered.to_parquet(
                OUT_DIR / f"off_products_{i:04d}.parquet", index=False
            )
            rows_kept += len(filtered)

        print(f"chunk {i:>3}  read={rows_read:>9,}  kept={rows_kept:>7,}")

    print(f"\nComplete. {rows_kept:,} of {rows_read:,} rows retained "
          f"({rows_kept / rows_read:.2%}). Output: {OUT_DIR.resolve()}")


if __name__ == "__main__":
    main()