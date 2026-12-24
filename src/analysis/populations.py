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


# Price-path groups used for the projection and trend slides (start price range, step-up price range).
PRICE_PATH_GROUPS = {
    "all_paths": "every price path",
    "group5_to_2499": "start above $16.99 up to $19.99 (group 5. <=19.99), step-up $24.99",
    "b_start10_1699_to_max1999": "start $10.00–$16.99, step-up up to $19.99",
    "a_start10_1499_to_max1699": "start $10.00–$14.99, step-up up to $16.99",
}
_PATH_RULES = {
    "all_paths": (-1.0, 1e9, -1.0, 1e9),
    "group5_to_2499": (16.99, 19.99, 24.99, 24.99),
    "b_start10_1699_to_max1999": (9.999, 16.99, 0.0, 19.99),
    "a_start10_1499_to_max1699": (9.999, 14.99, 0.0, 16.99),
}


def in_price_path_group(rows: pd.DataFrame, group: str) -> pd.Series:
    """True where start price is in (low, high] and step-up price in [low, high] for the group."""
    start_gt, start_le, step_ge, step_le = _PATH_RULES[group]
    return (rows["start_price"].gt(start_gt) & rows["start_price"].le(start_le)
            & rows["step_up_price"].ge(step_ge) & rows["step_up_price"].le(step_le))
