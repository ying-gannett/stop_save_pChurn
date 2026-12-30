"""Build the segment-scan pivot workbook from notebook 06's segment_cube.csv.

The workbook holds the cube as an Excel table plus pivot tables over it. Ratios are pivot calculated fields,
so they are computed from summed numerators and denominators at whatever level the pivot is grouped. The
pivot cache refreshes when the file is opened in Excel.

Usage:
    uv run python src/workbooks/build_segment_pivots.py --cutoff 2026-12-06
    uv run python src/workbooks/build_segment_pivots.py --cube path/to/segment_cube.csv --out path/to/file.xlsx
"""

from __future__ import annotations

import argparse
import re
import shutil
import tempfile
import zipfile
from pathlib import Path
from xml.sax.saxutils import escape

import pandas as pd
from openpyxl import Workbook
from openpyxl.styles import Alignment, Font
from openpyxl.worksheet.table import Table, TableStyleInfo

REPO = Path(__file__).resolve().parents[2]
TABLE_NAME = "segment_cube"
DATA_SHEET = "segment cube"
FONT = "Arial"

TEXT_FIELDS = ["cutoff", "cohort", "treatment", "src_risk_tier", "start_price_group", "path",
               "first_contact_channel", "contact_period", "user_group"]

# Alternative price grouping (v2): start-price groups 3 and 4 merge into $10–$16.99, and in that group every
# step-up up to $19.99 becomes one "Up to 19.99" group. Other step-ups keep their exact price.
START_GROUP_V2 = {"1. <=4.99": "1. <=4.99", "2. <=9.99": "2. <=9.99", "3. <=14.99": "3. <=16.99",
                  "4. <=16.99": "3. <=16.99", "5. <=19.99": "4. <=19.99", "6. >19.99 or null": "5. >19.99 or null"}
START_LABEL_V2 = {"1. <=4.99": "≤$4.99", "2. <=9.99": "$5–$9.99", "3. <=16.99": "$10–$16.99",
                  "4. <=19.99": "$17–$19.99", "5. >19.99 or null": ">$19.99"}
UP_TO_1999 = "Up to 19.99"
V2_FIELDS = ["start_price_group_v2", "step_up_group_v2", "path_v2"]

# Calculated fields: (cache field name, formula). Cache names differ from the displayed value names,
# because Excel does not allow a value name that equals a field name.
CALCULATED = [
    ("calc_save_rate_180", "IFERROR('retained_day_180'/'contacts_day_180',0)"),
    ("calc_projected_cnrc_180", "IFERROR('projection_revenue_day_180'/'projection_contacts',0)"),
    ("calc_share_projected", "IFERROR(1-'projection_observed_revenue'/'projection_revenue_day_180',0)"),
    # No IFERROR: shows #DIV/0! where the treatment has no projected contacts or Control's Projected CNRC is $0.
    ("calc_pct_of_control", "('projection_revenue_day_180'/'projection_contacts')/"
                            "('ctrl_projection_revenue_day_180'/'ctrl_projection_contacts')"),
]

# Measures copied from Control onto every treatment's row of the same segment, so "% of Control" is a calculated field
# that sums Control over exactly the segments in each pivot cell (Excel's "Show Values As: % Of" mishandles
# totals when Control is $0).
CONTROL_MEASURES = ["projection_contacts", "projection_revenue_day_180"]

# Each sheet holds two pivot tables side by side over the same rows and columns:
# (name suffix, values as (display name, source field, number format key))
VALUE_SETS = [
    ("Day180", [("Contacts at day 180", "contacts_day_180", "count"),
                ("Save rate, day 180", "calc_save_rate_180", "pct")]),
    ("Projected", [("Projected contacts", "projection_contacts", "count"),
                   ("Projected CNRC, day 180", "calc_projected_cnrc_180", "usd"),
                   ("Projected CNRC, % of Control", "calc_pct_of_control", "pct0"),
                   ("Share projected", "calc_share_projected", "pct")]),
]
GAP_COLUMNS = 1  # blank columns between the two pivot tables
HIGHLIGHT = "Projected CNRC, % of Control"
# Color scale on HIGHLIGHT: white at or below 100% of Control, deepening green up to SCALE_TOP and above.
SCALE_TOP = 2.0
SCALE_ROWS = 3000  # pivot rows covered by the color scale

# Optional keys: "descending" (fields sorted Z→A), "hide" (field → items hidden from the pivot)
PIVOTS = [
    {"sheet": "By treatment", "name": "ByTreatment",
     "pages": [("user_group", "Regular User"), ("first_contact_channel", None)],
     "rows": ["cohort", "treatment"], "cols": []},
    {"sheet": "Path by treatment", "name": "PathByTreatment",
     "pages": [("user_group", "Regular User"), ("src_risk_tier", None)],
     "rows": ["cohort", "first_contact_channel", "path"], "cols": ["treatment"]},
    {"sheet": "Path x tier by treatment", "name": "PathTierByTreatment",
     "pages": [("user_group", "Regular User")],
     "rows": ["cohort", "first_contact_channel", "path", "src_risk_tier"], "cols": ["treatment"]},
    {"sheet": "Price x tier by treatment", "name": "PriceTierByTreatment",
     "pages": [("user_group", "Regular User")],
     "rows": ["cohort", "first_contact_channel", "start_price_group", "step_up_price"],
     "cols": ["treatment", "src_risk_tier"],
     "descending": ["treatment"], "hide": {"cohort": ["Two-Offer Cohort"]}},
    {"sheet": "Path v2 by treatment", "name": "PathV2ByTreatment",
     "pages": [("user_group", "Regular User"), ("src_risk_tier", None)],
     "rows": ["cohort", "first_contact_channel", "path_v2"], "cols": ["treatment"]},
    {"sheet": "Path v2 x tier by treatment", "name": "PathV2TierByTreatment",
     "pages": [("user_group", "Regular User")],
     "rows": ["cohort", "first_contact_channel", "path_v2", "src_risk_tier"], "cols": ["treatment"]},
]
AXIS_NUMBERS = ["step_up_price"]  # numeric fields used on a pivot axis

NS_MAIN = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"
NS_R = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
NS_PKG = "http://schemas.openxmlformats.org/package/2006/relationships"
REL_CACHE = NS_R + "/pivotCacheDefinition"
REL_RECORDS = NS_R + "/pivotCacheRecords"
REL_PIVOT = NS_R + "/pivotTable"
CT_CACHE = "application/vnd.openxmlformats-officedocument.spreadsheetml.pivotCacheDefinition+xml"
CT_RECORDS = "application/vnd.openxmlformats-officedocument.spreadsheetml.pivotCacheRecords+xml"
CT_PIVOT = "application/vnd.openxmlformats-officedocument.spreadsheetml.pivotTable+xml"

ABOUT = [
    ("Segment scan pivots", None),
    ("Source", "outputs/{cutoff}/06_segment_scan/tables/segment_cube.csv (notebook 06_segment_scan), "
               "data through {cutoff}. The cube is on the 'segment cube' sheet as the table segment_cube."),
    ("Rows", "One row per cohort × treatment × pChurn tier × start price × step-up price × first contact channel × "
             "contact period × user group, with counts and revenue sums only. Each segment has a row for every treatment "
             "of its cohort (zeros where a treatment has no contacts there), and ctrl_projection_contacts and "
             "ctrl_projection_revenue_day_180 repeat Control's values for that segment on every treatment's row."),
    ("Price path", "path = start-price group → step-up price, e.g. '$17–$19.99 → $24.99'."),
    ("Price path v2", "path_v2 (sheets 'Path v2 …'): start prices grouped as ≤$4.99, $5–$9.99, $10–$16.99 and "
                      "$17–$19.99 (start_price_group_v2). Step-ups keep their exact price (step_up_group_v2), except "
                      "that in $10–$16.99 every step-up up to $19.99 is one group, 'Up to 19.99'."),
    ("Layout", "Each sheet has two pivot tables over the same rows and columns: Contacts at day 180 and Save rate "
               "on the left, the projected measures on the right. Their filters are separate, so set both."),
    ("Contacts at day 180", "Contacts followed at least 180 days (Sum of contacts_day_180)."),
    ("Save rate, day 180", "retained_day_180 / contacts_day_180: share of day-180 contacts still active at day 180."),
    ("Projected contacts", "Regular Users followed at least 30 days (Sum of projection_contacts): the denominator of "
                           "Projected CNRC. Usually larger than Contacts at day 180."),
    ("Projected CNRC, day 180", "projection_revenue_day_180 / projection_contacts: day-180 revenue per contact for "
                                "all Regular Users followed at least 30 days, using standardized revenue "
                                "(observed through the cutoff plus the retention-curve projection for the rest)."),
    ("Projected CNRC, % of Control", "The treatment's Projected CNRC ÷ Control's Projected CNRC over the same segments "
                                     "(Control = 100%), from the ctrl_ columns. #DIV/0! where Control's Projected "
                                     "CNRC is $0 or the treatment has no projected contacts. Ignore it on total rows and "
                                     "columns that pool the treatments. Cells are "
                                     "white below 100% and shade green from 100% to 200% (darkest at 200% and above). "
                                     "The shading is a pivot conditional format, so it follows the value when the pivot "
                                     "is rearranged."),
    ("Share projected", "1 − projection_observed_revenue / projection_revenue_day_180: the part of projected "
                        "day-180 revenue that is not yet observed."),
    ("Filters", "Each pivot opens filtered to Regular Users. Projected CNRC and Share projected are computed for "
                "Regular Users only, so they read 0 for Gamers."),
    ("Empty cells", "Save rate, Projected CNRC and Share projected show 0 where their denominator is 0 (for example, "
                    "Save rate where Contacts at day 180 is 0)."),
    ("Groups", "Day-180 measures cover only contacts followed 180 days; Projected CNRC covers everyone followed 30+ "
               "days, so the two describe different groups of contacts."),
    ("Small cells", "Most path × tier × treatment cells have fewer than 30 contacts. Check segment_vs_control.csv for the "
                    "interval, q-value and backtest status of each comparison before relying on a cell."),
    ("Other measures", "Days 30 and 90, stops and raw-payment revenue are in the cube; add calculated fields the same "
                       "way, e.g. revenue_day_90 / contacts_day_90."),
    ("New data", "Rerun notebook 06 for the new cutoff, then: uv run python src/workbooks/build_segment_pivots.py "
                 "--cutoff <cutoff>"),
]


def load_cube(path: Path) -> pd.DataFrame:
    cube = pd.read_csv(path, dtype={c: "string" for c in TEXT_FIELDS})
    numeric = [c for c in cube.columns if c not in TEXT_FIELDS]
    cube[numeric] = cube[numeric].apply(pd.to_numeric).fillna(0)
    for c in TEXT_FIELDS:
        cube[c] = cube[c].fillna("(blank)")
    return add_v2_groups(add_control_columns(cube))


def add_v2_groups(cube: pd.DataFrame) -> pd.DataFrame:
    """Alternative price grouping, derived from start_price_group and step_up_price."""
    start = cube["start_price_group"].map(START_GROUP_V2)
    assert start.notna().all(), cube.loc[start.isna(), "start_price_group"].unique()
    up_to = start.eq("3. <=16.99") & cube["step_up_price"].le(19.99)
    step = cube["step_up_price"].map("{:.2f}".format).where(~up_to, UP_TO_1999)
    step_label = ("$" + cube["step_up_price"].map("{:.2f}".format)).where(~up_to, "up to $19.99")
    at = cube.columns.get_loc("path") + 1
    cube.insert(at, "start_price_group_v2", start)
    cube.insert(at + 1, "step_up_group_v2", step)
    cube.insert(at + 2, "path_v2", start.map(START_LABEL_V2) + " → " + step_label)
    return cube


def item_order(cube: pd.DataFrame, field: str) -> list:
    """Pivot item order: paths by start-price group then step-up price, step-up groups by price, others sorted."""
    values = cube[field].unique().tolist()
    if field in ("path", "path_v2", "step_up_group_v2"):
        group = "start_price_group_v2" if field != "path" else "start_price_group"
        key = cube.groupby(field).agg(g=(group, "min"), p=("step_up_price", "max"))
        if field == "step_up_group_v2":
            return sorted(values, key=lambda v: key.loc[v, "p"])
        return sorted(values, key=lambda v: (key.loc[v, "g"], key.loc[v, "p"]))
    return sorted(values)


def add_control_columns(cube: pd.DataFrame) -> pd.DataFrame:
    """Give every segment a row for each treatment of its cohort and copy Control's measures onto each of them."""
    measures = [c for c in cube.columns if c not in TEXT_FIELDS]
    keys = [c for c in cube.columns if c not in measures and c != "treatment"] + ["start_price", "step_up_price"]
    measures = [c for c in measures if c not in keys]
    treatments = cube[["cohort", "treatment"]].drop_duplicates()
    grid = cube[keys].drop_duplicates().merge(treatments, on="cohort")
    full = grid.merge(cube, on=keys + ["treatment"], how="left")
    full[measures] = full[measures].fillna(0)
    control = (cube.loc[cube["treatment"].eq("Control"), keys + CONTROL_MEASURES]
               .rename(columns={c: f"ctrl_{c}" for c in CONTROL_MEASURES}))
    full = full.merge(control, on=keys, how="left")
    ctrl = [f"ctrl_{c}" for c in CONTROL_MEASURES]
    full[ctrl] = full[ctrl].fillna(0)
    assert len(full) == len(grid)
    is_control = full["treatment"].eq("Control")
    for c in CONTROL_MEASURES:
        assert (full.loc[is_control, c] - full.loc[is_control, f"ctrl_{c}"]).abs().max() < 1e-9
    for c in measures:
        assert abs(full[c].sum() - cube[c].sum()) < 1e-6
    return full[list(cube.columns) + ctrl].sort_values(["cohort", "treatment", "src_risk_tier", "start_price",
                                                        "step_up_price"]).reset_index(drop=True)


def write_base(cube: pd.DataFrame, cutoff: str, out: Path) -> None:
    wb = Workbook()
    about = wb.active
    about.title = "About"
    about["A1"] = ABOUT[0][0]
    about["A1"].font = Font(name=FONT, bold=True, size=14)
    for i, (label, text) in enumerate(ABOUT[1:], start=3):
        about.cell(i, 1, label).font = Font(name=FONT, bold=True)
        cell = about.cell(i, 2, text.format(cutoff=cutoff))
        cell.font = Font(name=FONT)
        cell.alignment = Alignment(wrap_text=True, vertical="top")
        about.cell(i, 1).alignment = Alignment(vertical="top")
    about.column_dimensions["A"].width = 24
    about.column_dimensions["B"].width = 110
    # Cells that register the number formats the pivots use.
    about["D1"], about["E1"] = 0, 0
    about["D1"].number_format = "0.0%"
    about["E1"].number_format = '"$"#,##0.00'
    about["D1"].font = about["E1"].font = Font(name=FONT, color="FFFFFF")

    for p in PIVOTS:
        wb.create_sheet(p["sheet"]).sheet_view.zoomScale = 90

    data = wb.create_sheet(DATA_SHEET)
    data.append(list(cube.columns))
    for row in cube.itertuples(index=False):
        data.append([None if pd.isna(v) else (v.item() if hasattr(v, "item") else v) for v in row])
    for cell in data[1]:
        cell.font = Font(name=FONT, bold=True)
    last = data.cell(1, cube.shape[1]).column_letter
    table = Table(displayName=TABLE_NAME, ref=f"A1:{last}{len(cube) + 1}")
    table.tableStyleInfo = TableStyleInfo(name="TableStyleLight9", showRowStripes=True)
    data.add_table(table)
    data.freeze_panes = "A2"
    for col in data.iter_cols(min_row=1, max_row=1):
        data.column_dimensions[col[0].column_letter].width = max(12, min(28, len(str(col[0].value)) + 2))
    wb.save(out)


def pivot_width(spec: dict, values: list, items: dict) -> int:
    """Largest number of sheet columns the pivot can take (every column item shown, with subtotals and total)."""
    blocks = 1
    for f in spec["cols"]:
        blocks = blocks * len(items[f]) + 1
    return 1 + len(values) * blocks


def highlight_columns(spec: dict, values: list, first_col: int) -> list[str]:
    """Sheet columns that hold HIGHLIGHT in the pivot's default compact layout (first_col holds the row labels).

    Only the starting range of the rule: Excel keeps a pivot-scoped rule on the value's cells after refreshes
    and layout changes.
    """
    k = [name for name, *_ in values].index(HIGHLIGHT)
    if spec["cols"]:
        return [column_letter(first_col + 1 + len(values) * block + k) for block in range(3)]
    return [column_letter(first_col + 1 + k)]


def color_scale_xml(spec: dict, values: list, first_col: int) -> str:
    """Worksheet rule for HIGHLIGHT, marked as belonging to the pivot table (pivot="1")."""
    top = len(spec["pages"]) + 2
    sqref = " ".join(f"{c}{top}:{c}{top + SCALE_ROWS}" for c in highlight_columns(spec, values, first_col))
    return (f'<conditionalFormatting pivot="1" sqref="{sqref}"><cfRule type="colorScale" priority="1"><colorScale>'
            f'<cfvo type="num" val="1"/><cfvo type="num" val="{SCALE_TOP:g}"/>'
            f'<color rgb="FFFFFFFF"/><color rgb="FF63BE7B"/></colorScale></cfRule></conditionalFormatting>')


def pivot_conditional_xml(values: list) -> str:
    """Pivot-table side of the rule: applies it to all cells showing HIGHLIGHT values."""
    names = [name for name, *_ in values]
    if HIGHLIGHT not in names:
        return ""
    return ('<conditionalFormats count="1"><conditionalFormat scope="data" priority="1"><pivotAreas count="1">'
            '<pivotArea outline="0" collapsedLevelsAreSubtotals="1" fieldPosition="0"><references count="1">'
            f'<reference field="4294967294" count="1" selected="0"><x v="{names.index(HIGHLIGHT)}"/></reference>'
            '</references></pivotArea></pivotAreas></conditionalFormat></conditionalFormats>')


def num_format_ids(styles_xml: str) -> dict[str, int]:
    found = {code: int(i) for i, code in re.findall(r'<numFmt numFmtId="(\d+)" formatCode="([^"]*)"', styles_xml)}
    return {"count": 3, "pct": found["0.0%"], "pct0": 9, "usd": found["&quot;$&quot;#,##0.00"]}


def xml_attr(v: str) -> str:
    return escape(v, {'"': "&quot;"})


def number_items(values: pd.Series) -> str:
    integer = ' containsInteger="1"' if bool((values == values.round()).all()) else ""
    return (f'<sharedItems containsSemiMixedTypes="0" containsString="0" containsNumber="1"{integer} '
            f'minValue="{values.min():.15g}" maxValue="{values.max():.15g}"/>')


def cache_xml(cube: pd.DataFrame, items: dict[str, list[str]]) -> tuple[str, str]:
    fields = []
    for c in cube.columns:
        if c in AXIS_NUMBERS:
            body = "".join(f'<n v="{v:.15g}"/>' for v in items[c])
            fields.append(f'<cacheField name="{xml_attr(c)}" numFmtId="0"><sharedItems containsSemiMixedTypes="0" '
                          f'containsString="0" containsNumber="1" minValue="{min(items[c]):.15g}" '
                          f'maxValue="{max(items[c]):.15g}" count="{len(items[c])}">{body}</sharedItems></cacheField>')
        elif c in items:
            body = "".join(f'<s v="{xml_attr(v)}"/>' for v in items[c])
            fields.append(f'<cacheField name="{xml_attr(c)}" numFmtId="0"><sharedItems count="{len(items[c])}">'
                          f'{body}</sharedItems></cacheField>')
        else:
            fields.append(f'<cacheField name="{xml_attr(c)}" numFmtId="0">{number_items(cube[c])}</cacheField>')
    for name, formula in CALCULATED:
        fields.append(f'<cacheField name="{name}" numFmtId="0" formula="{xml_attr(formula)}" databaseField="0"/>')
    definition = (
        f'<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n'
        f'<pivotCacheDefinition xmlns="{NS_MAIN}" xmlns:r="{NS_R}" r:id="rId1" refreshOnLoad="1" '
        f'createdVersion="6" refreshedVersion="6" minRefreshableVersion="3" recordCount="{len(cube)}">'
        f'<cacheSource type="worksheet"><worksheetSource name="{TABLE_NAME}"/></cacheSource>'
        f'<cacheFields count="{len(fields)}">{"".join(fields)}</cacheFields></pivotCacheDefinition>')

    index = {c: {v: i for i, v in enumerate(items[c])} for c in items}
    rows = []
    for rec in cube.itertuples(index=False):
        cells = []
        for c, v in zip(cube.columns, rec):
            cells.append(f'<x v="{index[c][v]}"/>' if c in index else f'<n v="{float(v):.15g}"/>')
        rows.append("<r>" + "".join(cells) + "</r>")
    records = (f'<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n'
               f'<pivotCacheRecords xmlns="{NS_MAIN}" xmlns:r="{NS_R}" count="{len(cube)}">'
               f'{"".join(rows)}</pivotCacheRecords>')
    return definition, records


def pivot_xml(spec: dict, name: str, values: list, first_col: int, fields: list[str], items: dict[str, list],
              fmt: dict[str, int]) -> str:
    pos = {f: i for i, f in enumerate(fields)}
    page = {f for f, _ in spec["pages"]}
    data = {src for _, src, _ in values}
    calc = {name for name, _ in CALCULATED}
    pfs = []
    for f in fields:
        axis = "axisRow" if f in spec["rows"] else "axisCol" if f in spec["cols"] else "axisPage" if f in page else None
        if axis:
            order = range(len(items[f]))
            sort = ""
            if f in spec.get("descending", []):
                order, sort = reversed(order), ' sortType="descending"'
            hidden = spec.get("hide", {}).get(f, [])
            its = "".join(('<item h="1"' if items[f][i] in hidden else "<item") + f' x="{i}"/>' for i in order)
            pfs.append(f'<pivotField axis="{axis}" showAll="0"{sort}><items count="{len(items[f]) + 1}">{its}'
                       f'<item t="default"/></items></pivotField>')
        elif f in calc:
            pfs.append('<pivotField dataField="1" dragToRow="0" dragToCol="0" dragToPage="0" showAll="0" '
                       'defaultSubtotal="0"/>')
        elif f in data:
            pfs.append('<pivotField dataField="1" showAll="0"/>')
        else:
            pfs.append('<pivotField showAll="0"/>')

    n_pages = len(spec["pages"])
    top = n_pages + 2
    last_col = column_letter(first_col + pivot_width(spec, values, items) - 1)
    location = (f'<location ref="{column_letter(first_col)}{top}:{last_col}{top + 3}" firstHeaderRow="1" '
                f'firstDataRow="{2 + len(spec["cols"])}" firstDataCol="1" rowPageCount="{n_pages}" colPageCount="1"/>')
    row_fields = "".join(f'<field x="{pos[f]}"/>' for f in spec["rows"])
    col_fields = "".join(f'<field x="{pos[f]}"/>' for f in spec["cols"]) + '<field x="-2"/>'
    pages = ""
    for f, selected in spec["pages"]:
        item = f' item="{items[f].index(selected)}"' if selected else ""
        pages += f'<pageField fld="{pos[f]}"{item} hier="-1"/>'
    data_fields = ""
    for label, src, key in values:
        data_fields += (f'<dataField name="{xml_attr(label)}" fld="{pos[src]}" baseField="0" baseItem="0" '
                        f'numFmtId="{fmt[key]}"/>')
    return (
        f'<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n'
        f'<pivotTableDefinition xmlns="{NS_MAIN}" name="{name}" cacheId="1" applyNumberFormats="0" '
        f'applyBorderFormats="0" applyFontFormats="0" applyPatternFormats="0" applyAlignmentFormats="0" '
        f'applyWidthHeightFormats="1" dataCaption="Values" updatedVersion="6" minRefreshableVersion="3" '
        f'itemPrintTitles="1" createdVersion="6" indent="0" outline="1" outlineData="1" multipleFieldFilters="0">'
        f'{location}<pivotFields count="{len(fields)}">{"".join(pfs)}</pivotFields>'
        f'<rowFields count="{len(spec["rows"])}">{row_fields}</rowFields>'
        f'<colFields count="{len(spec["cols"]) + 1}">{col_fields}</colFields>'
        f'<pageFields count="{n_pages}">{pages}</pageFields>'
        f'<dataFields count="{len(values)}">{data_fields}</dataFields>'
        f'{pivot_conditional_xml(values)}<pivotTableStyleInfo name="PivotStyleLight16" showRowHeaders="1" showColHeaders="1" showRowStripes="0" '
        f'showColStripes="0" showLastColumn="1"/></pivotTableDefinition>')


def column_letter(n: int) -> str:
    s = ""
    while n:
        n, r = divmod(n - 1, 26)
        s = chr(65 + r) + s
    return s


def rels(entries: list[tuple[str, str, str]]) -> str:
    body = "".join(f'<Relationship Id="{i}" Type="{t}" Target="{target}"/>' for i, t, target in entries)
    return f'<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n<Relationships xmlns="{NS_PKG}">{body}</Relationships>'


def add_pivots(cube: pd.DataFrame, path: Path) -> None:
    items = {c: item_order(cube, c) for c in TEXT_FIELDS + V2_FIELDS + AXIS_NUMBERS}
    fields = list(cube.columns) + [name for name, _ in CALCULATED]
    with zipfile.ZipFile(path) as z:
        parts = {n: z.read(n) for n in z.namelist()}

    workbook = parts["xl/workbook.xml"].decode()
    wb_rels = parts["xl/_rels/workbook.xml.rels"].decode()
    sheet_files = dict(re.findall(r'<sheet [^>]*name="([^"]+)"[^>]*r:id="(rId\d+)"', workbook))
    targets = dict(re.findall(r'Id="(rId\d+)"[^>]*Target="([^"]+)"', wb_rels)
                   + [(b, a) for a, b in re.findall(r'Target="([^"]+)"[^>]*Id="(rId\d+)"', wb_rels)])
    fmt = num_format_ids(parts["xl/styles.xml"].decode())

    definition, records = cache_xml(cube, items)
    parts["xl/pivotCache/pivotCacheDefinition1.xml"] = definition.encode()
    parts["xl/pivotCache/pivotCacheRecords1.xml"] = records.encode()
    parts["xl/pivotCache/_rels/pivotCacheDefinition1.xml.rels"] = rels(
        [("rId1", REL_RECORDS, "pivotCacheRecords1.xml")]).encode()

    content_types = parts["[Content_Types].xml"].decode()
    overrides = [f'<Override PartName="/xl/pivotCache/pivotCacheDefinition1.xml" ContentType="{CT_CACHE}"/>',
                 f'<Override PartName="/xl/pivotCache/pivotCacheRecords1.xml" ContentType="{CT_RECORDS}"/>']

    n = 0
    for spec in PIVOTS:
        sheet_target = targets[sheet_files[spec["sheet"]]].lstrip("/").removeprefix("xl/")
        sheet_part = f"xl/{sheet_target}"
        rel_path = f"xl/worksheets/_rels/{sheet_target.split('/')[-1]}.rels"
        if rel_path in parts:
            raise RuntimeError(f"{rel_path} already exists")
        sheet_rels, rules, first_col = [], "", 1
        for suffix, values in VALUE_SETS:
            n += 1
            parts[f"xl/pivotTables/pivotTable{n}.xml"] = pivot_xml(
                spec, f"{spec['name']}_{suffix}", values, first_col, fields, items, fmt).encode()
            parts[f"xl/pivotTables/_rels/pivotTable{n}.xml.rels"] = rels(
                [("rId1", REL_CACHE, "../pivotCache/pivotCacheDefinition1.xml")]).encode()
            overrides.append(f'<Override PartName="/xl/pivotTables/pivotTable{n}.xml" ContentType="{CT_PIVOT}"/>')
            sheet_rels.append((f"rId{len(sheet_rels) + 1}", REL_PIVOT, f"../pivotTables/pivotTable{n}.xml"))
            if HIGHLIGHT in [label for label, *_ in values]:
                rules += color_scale_xml(spec, values, first_col)
            first_col += pivot_width(spec, values, items) + GAP_COLUMNS
        parts[rel_path] = rels(sheet_rels).encode()
        sheet_xml = parts[sheet_part].decode()
        anchor = "<pageMargins" if "<pageMargins" in sheet_xml else "</worksheet>"
        parts[sheet_part] = sheet_xml.replace(anchor, rules + anchor, 1).encode()

    parts["[Content_Types].xml"] = content_types.replace("</Types>", "".join(overrides) + "</Types>").encode()
    cache_rid = "rIdPivotCache1"
    parts["xl/_rels/workbook.xml.rels"] = wb_rels.replace(
        "</Relationships>",
        f'<Relationship Id="{cache_rid}" Type="{REL_CACHE}" Target="pivotCache/pivotCacheDefinition1.xml"/>'
        "</Relationships>").encode()
    caches = f'<pivotCaches xmlns:r="{NS_R}"><pivotCache cacheId="1" r:id="{cache_rid}"/></pivotCaches>'
    for anchor in ("</calcPr>", "<calcPr", "</definedNames>", "</sheets>"):
        if anchor in workbook:
            if anchor == "<calcPr":
                end = workbook.index("/>", workbook.index(anchor)) + 2
                workbook = workbook[:end] + caches + workbook[end:]
            else:
                workbook = workbook.replace(anchor, anchor + caches, 1)
            break
    parts["xl/workbook.xml"] = workbook.encode()

    tmp = Path(tempfile.mkstemp(suffix=".xlsx")[1])
    with zipfile.ZipFile(tmp, "w", zipfile.ZIP_DEFLATED) as z:
        for name in ["[Content_Types].xml"] + [n for n in parts if n != "[Content_Types].xml"]:
            z.writestr(name, parts[name])
    shutil.move(tmp, path)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--cutoff", help="analysis cutoff, e.g. 2026-12-06")
    parser.add_argument("--cube", type=Path, help="segment_cube.csv (default: the cutoff's notebook 06 output)")
    parser.add_argument("--out", type=Path, help="workbook path (default: next to the notebook 06 outputs)")
    args = parser.parse_args()
    if not args.cube and not args.cutoff:
        parser.error("give --cutoff or --cube")
    scan_dir = REPO / "outputs" / str(args.cutoff) / "06_segment_scan"
    cube_path = args.cube or scan_dir / "tables" / "segment_cube.csv"
    out = args.out or scan_dir / "segment_scan_pivots.xlsx"
    cube = load_cube(cube_path)
    cutoff = args.cutoff or str(cube["cutoff"].iloc[0])
    out.parent.mkdir(parents=True, exist_ok=True)
    write_base(cube, cutoff, out)
    add_pivots(cube, out)
    print(f"Wrote {out.relative_to(REPO) if out.is_relative_to(REPO) else out} ({len(cube):,} cube rows, "
          f"{len(PIVOTS) * len(VALUE_SETS)} pivot tables on {len(PIVOTS)} sheets)")


if __name__ == "__main__":
    main()
