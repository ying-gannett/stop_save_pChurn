"""Retention-curve projection of CNRC to a later day, for contacts not followed that long yet.

For each contact with F days of follow-up and a target day H:
  * payments through day F are kept as they are; a contact that stopped by day F adds nothing more;
  * a contact still retained at day F adds the bills still due by day H:
        remaining monthly bills (from day F, or from the price-effective date if later, to day H; 30.44 days a bill)
      x monthly amount (latest standardized payment by day F; the assigned offer price if none yet)
      x average chance of staying over that period, (1 + S(H) / S(F)) / 2.
S(d) is the share still retained at day d among contacts followed at least 180 days, in the same arm and pChurn
tier (the arm-level curve where a tier has fewer than 30 such contacts). Past day 180 the curve continues at each
arm's average daily stop rate after day 180, measured on contacts followed past day 180.
The backtest applies the same method to contacts that reached day H, as if only F days were observed.
"""

import numpy as np
import pandas as pd

DAYS_PER_BILL = 30.44
MIN_TIER_CONTACTS = 30


def retention_curve(base: pd.DataFrame, max_day: int = 180) -> pd.DataFrame:
    """S(d) for d = 30..max_day, one row per (treatment, src_risk_tier) present in `base`."""
    days = np.arange(30, 181)
    mature = base.loc[base["days_followed"].ge(180)]
    retained = pd.DataFrame(~(mature["stop_day"].to_numpy()[:, None] <= days), columns=days, index=mature.index)
    keys = mature[["treatment", "src_risk_tier"]].astype(str)
    by_tier = retained.groupby([keys["treatment"], keys["src_risk_tier"]]).mean()
    tier_n = keys.value_counts()
    by_arm = retained.groupby(keys["treatment"]).mean()

    rows = []
    for (treatment, tier) in base[["treatment", "src_risk_tier"]].astype(str).drop_duplicates().itertuples(index=False):
        use_tier = tier_n.get((treatment, tier), 0) >= MIN_TIER_CONTACTS
        rows.append(pd.Series(by_tier.loc[(treatment, tier)] if use_tier else by_arm.loc[treatment],
                              name=(treatment, tier)))
    curve = pd.DataFrame(rows)
    curve.index = pd.MultiIndex.from_tuples(curve.index, names=["treatment", "src_risk_tier"])

    if max_day > 180:
        late = base.loc[base["days_followed"].gt(180) & ~base["stop_day"].le(180)]
        stopped = late["stop_day"].between(181, late["days_followed"])
        at_risk = late["stop_day"].where(stopped, late["days_followed"]) - 180
        rate = stopped.groupby(late["treatment"].astype(str)).sum() / at_risk.groupby(late["treatment"].astype(str)).sum()
        extra = np.arange(181, max_day + 1)
        factor = (1 - rate.reindex(curve.index.get_level_values("treatment")).to_numpy())[:, None] ** (extra - 180)
        curve = pd.concat([curve, pd.DataFrame(curve[180].to_numpy()[:, None] * factor, index=curve.index,
                                               columns=extra)], axis=1)
    return curve


def project(rows: pd.DataFrame, pays: pd.DataFrame, curve: pd.DataFrame, horizon: int,
            observed_days: pd.Series | int | None = None) -> pd.DataFrame:
    """Projected revenue through `horizon` for each contact.

    observed_days: days of follow-up to use (default: min(horizon, days_followed)); pass a smaller number
    for a backtest. Returns rows with observed_days, observed_revenue, projected_revenue and, where the contact
    was followed at least `horizon` days, actual_revenue.
    """
    rows = rows.copy()
    f = rows["days_followed"].clip(upper=horizon) if observed_days is None else observed_days
    rows["observed_days"] = pd.Series(f, index=rows.index).astype(int)
    p = pays.loc[pays["id_subscrip"].isin(rows["id_subscrip"])].merge(
        rows[["id_subscrip", "observed_days"]], on="id_subscrip")
    seen = p.loc[p["day"].le(p["observed_days"])]
    rows["observed_revenue"] = rows["id_subscrip"].map(seen.groupby("id_subscrip")["paid_amount_standardized"].sum()).fillna(0.0)
    latest = seen.sort_values("payment_date").groupby("id_subscrip")["paid_amount_standardized"].last()
    monthly = rows["id_subscrip"].map(latest).fillna(rows["stop_save_price"])
    actual = p.loc[p["day"].le(horizon)].groupby("id_subscrip")["paid_amount_standardized"].sum()
    rows["actual_revenue"] = rows["id_subscrip"].map(actual).fillna(0.0).where(rows["days_followed"].ge(horizon))

    effective_day = (rows["pricing_effective_date"] - rows["first_contact_date"]).dt.days
    start = np.maximum(rows["observed_days"], effective_day - 1)
    remaining_bills = (horizon - start).clip(lower=0) / DAYS_PER_BILL
    key = pd.MultiIndex.from_frame(rows[["treatment", "src_risk_tier"]].astype(str))
    s_f = curve.stack().reindex(pd.MultiIndex.from_arrays(
        [key.get_level_values(0), key.get_level_values(1), rows["observed_days"]])).to_numpy()
    s_h = curve[horizon].reindex(key).to_numpy()
    avg_survival = pd.Series((1 + s_h / np.where(s_f == 0, np.nan, s_f)) / 2, index=rows.index).fillna(1.0)
    still_open = ~rows["stop_day"].le(rows["observed_days"]) & rows["observed_days"].lt(horizon)
    rows["projected_revenue"] = rows["observed_revenue"] + (remaining_bills * monthly * avg_survival).where(still_open, 0.0)
    return rows


def summarize(rows: pd.DataFrame, by: list[str], horizon: int) -> pd.DataFrame:
    """Projected CNRC per group, the share of it that is projected, and the actual CNRC where every row has it."""
    t = rows.groupby(by, observed=True, dropna=False).agg(
        contacts=("id_subscrip", "size"),
        contacts_fully_observed=("observed_days", lambda d: int(d.ge(horizon).sum())),
        avg_observed_days=("observed_days", "mean"),
        observed=("observed_revenue", "sum"), projected=("projected_revenue", "sum"),
        actual=("actual_revenue", "sum"), actual_known=("actual_revenue", "count"),
    ).reset_index()
    return t.assign(
        cnrc_observed=t["observed"] / t["contacts"],
        cnrc_projected=t["projected"] / t["contacts"],
        share_projected=1 - t["observed"] / t["projected"].where(t["projected"] > 0),
        cnrc_actual=(t["actual"] / t["contacts"]).where(t["actual_known"].eq(t["contacts"])),
    ).drop(columns=["observed", "projected", "actual", "actual_known"])
