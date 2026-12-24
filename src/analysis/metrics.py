"""Outcome metrics at a fixed number of days after first contact.

Rules (same as the December 18 readout):
  * Day H uses contacts with at least H days of follow-up, and their outcomes through exactly day H.
  * Stopped by day H: voluntary stop on or before day H (a stop on the contact date counts on day 0).
  * CNRC through day H: payments dated on or before first contact + H days, divided by all eligible contacts,
    including those who stopped or never paid. Standardized payments (floored at the arm's offer) by default.
"""

import pandas as pd

KEYS = ["id_subscrip", "billing_account"]


def payment_days(contacts: pd.DataFrame, payments: pd.DataFrame) -> pd.DataFrame:
    """Payments of these contacts, with the payment's day since first contact."""
    rows = payments.merge(contacts[[*KEYS, "first_contact_date"]], on=KEYS)
    return rows.assign(day=(rows["payment_date"] - rows["first_contact_date"]).dt.days)


def at_day(contacts: pd.DataFrame, pays: pd.DataFrame, day: int | None = None,
           amount: str = "paid_amount_standardized") -> pd.DataFrame:
    """Contacts eligible at `day` with stopped, retained and revenue columns.

    day=None gives the latest snapshot: every contact, outcomes through the cutoff.
    """
    if day is None:
        rows, window = contacts.copy(), pays
        rows["stopped"] = rows["stop_day"].notna()
    else:
        rows, window = contacts.loc[contacts["days_followed"].ge(day)].copy(), pays.loc[pays["day"].le(day)]
        rows["stopped"] = rows["stop_day"].le(day)
    rows["retained"] = ~rows["stopped"]
    rows["revenue"] = rows["id_subscrip"].map(window.groupby("id_subscrip")[amount].sum()).fillna(0.0)
    return rows


def landmarks(contacts: pd.DataFrame, pays: pd.DataFrame, days, snapshot: bool = False,
              **kwargs) -> pd.DataFrame:
    """at_day for several days stacked, with a `day` column (NaN = latest snapshot)."""
    frames = [at_day(contacts, pays, None, **kwargs).assign(day=float("nan"))] if snapshot else []
    frames += [at_day(contacts, pays, day, **kwargs).assign(day=day) for day in days]
    return pd.concat(frames, ignore_index=True)


def scorecard(rows: pd.DataFrame, by: list[str]) -> pd.DataFrame:
    """Contacts, stops, save rate, CNRC and revenue per retained contact for each group."""
    result = (
        rows.groupby(by, observed=True, dropna=False)
        .agg(contacts=("id_subscrip", "size"), voluntary_stops=("stopped", "sum"),
             retained=("retained", "sum"), revenue=("revenue", "sum"))
        .reset_index()
    )
    return result.assign(
        save_rate=result["retained"] / result["contacts"],
        cnrc=result["revenue"] / result["contacts"],
        revenue_per_retained=result["revenue"] / result["retained"].where(result["retained"] > 0),
    )
