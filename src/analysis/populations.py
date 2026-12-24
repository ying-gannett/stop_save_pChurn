"""Readout populations built from the analysis extracts (src/extract.py)."""

from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
TREATMENTS = ["Control", "Midpoint", "Tiered"]
TIERS = ["1. Low", "2. Med-Low", "3. Medium", "4. Med-High"]
COLORS = {"Control": "#18734A", "Midpoint": "#2563B8", "Tiered": "#7848A5"}


def load_extracts(cutoff) -> dict[str, pd.DataFrame]:
    """All parquet extracts pulled for a cutoff, keyed by name (subscriptions, payments, ...)."""
    folder = ROOT / "data" / "extracts" / str(cutoff)
    if not folder.is_dir():
        raise FileNotFoundError(f"No extracts in {folder}; run `python -m src.extract --cutoff {cutoff}`")
    return {path.stem: pd.read_parquet(path) for path in sorted(folder.glob("*.parquet"))}


def qualifying_contacts(subscriptions: pd.DataFrame, cutoff) -> pd.DataFrame:
    """P2-filtered subscriptions with a first contact by the cutoff that were saved or stopped voluntarily.

    Adds:
      days_followed : days from first contact to the cutoff
      stop_day      : days from first contact to the voluntary stop, if it happened by the cutoff
                      (a stop on the contact date is day 0)
    """
    cutoff = pd.Timestamp(cutoff)
    rows = subscriptions.loc[
        subscriptions["in_p2_filtered"]
        & subscriptions["first_contact_date"].le(cutoff)
        & subscriptions["churn_code"].isin([0, 1])
    ].copy()
    stop = rows["perm_stop_date"].where(rows["churn_code"].eq(1))
    observed = stop.between(rows["first_contact_date"], cutoff)
    rows["stop_day"] = (stop - rows["first_contact_date"]).dt.days.where(observed)
    rows["days_followed"] = (cutoff - rows["first_contact_date"]).dt.days
    rows["treatment"] = pd.Categorical(rows["treatment"], TREATMENTS, ordered=True)
    return rows


def regular_users(contacts: pd.DataFrame) -> pd.DataFrame:
    """Contacts with no repeat stop-save and no repeat restart (P2 final labels)."""
    return contacts.loc[contacts["user_group"].eq("Regular User")]
