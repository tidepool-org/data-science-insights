"""The diagnosis series of the by-diagnosis-group outputs, shared by the
analyses of the transition window (8-1, 8-2, 8-3, 8-4, and IR-1).

An analysis loads its population twice through utils.data_loading: the
primary diagnosis groups for its headline outputs, and every group
(`diagnosis_groups=None`) for the by-group outputs. This module holds what
the by-group outputs share: the series a population is cut into, the number
of users below which a series is reported as a count only, and the table
builder that applies an analysis's own table function to each series.

The definitions were written in analysis 8-1 (2026-11-03 and 2026-11-05) and
moved here on 2026-12-03, when the four preset analyses began to write their
results by diagnosis group as well.
"""

import pandas as pd

from .data_loading import LADA_DIAGNOSIS_GROUPS

# Diagnosis series of the by-group outputs: every group (MC, 2026-10-29 and
# 2026-11-05: track every diagnosis type, never filter to type 1 unseen; type
# 1 and LADA were drawn first on 2026-11-03). The series are disjoint and
# cover every group: a JAEB member whose profile label reads LADA is in the
# LADA series only, although the primary cohort keeps it.
DIAGNOSIS_SERIES = [
    ("Type 1", ("type1",)),
    ("LADA", LADA_DIAGNOSIS_GROUPS),
    ("Type 2", ("type2",)),
    ("Other", ("other",)),
    ("Unknown", ("unknown",)),
]
# The second series set analysis 8-1 also writes its by-group outputs for:
# type 1 beside LADA alone (MC, 2026-11-05: "In 8.1 also do just t1 vs lada").
TYPE1_LADA_SERIES = DIAGNOSIS_SERIES[:2]
# A series needs this many users to be drawn and tabulated as a result; below
# it, the series is a count only and open markers (STYLE.md §4; MC, 2026-11-03).
MIN_USERS_PER_SERIES = 5

USER_COLUMN = "_userId"
DIAGNOSIS_GROUP_COLUMN = "diagnosis_group"


def count_users(frame: pd.DataFrame, user_column=None) -> int:
    """The users of a frame: its rows when one row is one user (`user_column`
    None), the distinct values of `user_column` otherwise."""
    return len(frame) if user_column is None else int(frame[user_column].nunique())


def series_frames(frame_all_groups: pd.DataFrame, series=None, user_column=None):
    """The rows of each diagnosis series: (label, groups, frame, drawn).

    `frame_all_groups` carries a diagnosis_group column; `series` is the list
    of (label, groups) to cut, DIAGNOSIS_SERIES by default; `drawn` is whether
    the series has at least MIN_USERS_PER_SERIES users, counted by
    `count_users`.
    """
    cut = []
    for label, groups in (series or DIAGNOSIS_SERIES):
        frame = frame_all_groups[frame_all_groups[DIAGNOSIS_GROUP_COLUMN].isin(groups)].copy()
        cut.append((label, groups, frame, count_users(frame, user_column) >= MIN_USERS_PER_SERIES))
    return cut


def attach_diagnosis_group(frame: pd.DataFrame, rows_with_diagnosis_group: pd.DataFrame) -> pd.DataFrame:
    """A copy of `frame` with each user's diagnosis group as a column.

    Reads the user and diagnosis-group columns of `rows_with_diagnosis_group`
    (a loaded cohort or activation frame, any number of rows per user) and
    writes the group onto every row of `frame` by user. Raises when a user
    carries two groups or a user of `frame` has none, so a by-group table
    never counts a user twice or drops one unseen.
    """
    group_of_user = rows_with_diagnosis_group[[USER_COLUMN, DIAGNOSIS_GROUP_COLUMN]].drop_duplicates()
    users_with_two_groups = int(group_of_user[USER_COLUMN].duplicated().sum())
    assert users_with_two_groups == 0, f"{users_with_two_groups} user(s) carry more than one diagnosis group"
    attached = frame.drop(columns=[DIAGNOSIS_GROUP_COLUMN], errors="ignore").copy()
    attached[DIAGNOSIS_GROUP_COLUMN] = attached[USER_COLUMN].map(
        group_of_user.set_index(USER_COLUMN)[DIAGNOSIS_GROUP_COLUMN])
    users_without_group = int(attached[DIAGNOSIS_GROUP_COLUMN].isna().sum())
    assert users_without_group == 0, f"{users_without_group} row(s) belong to a user with no diagnosis group"
    return attached


def tables_by_diagnosis_series(frame_all_groups: pd.DataFrame, build_tables, build_count_rows,
                               series=None, user_column=None):
    """An analysis's tables once per diagnosis series, as one long table each.

    frame_all_groups  the analysis frame over every diagnosis group, with a
                      diagnosis_group column
    build_tables      the analysis's own table function: the frame of one
                      series in, a tuple of tables out (the same function
                      that builds the primary tables, so the statistics match)
    build_count_rows  for a series below MIN_USERS_PER_SERIES: the frame of
                      the series in, a tuple of row lists out, one list per
                      table, each row holding the row's labels and its count
                      and no statistic
    user_column       how users are counted (`count_users`); when given, the
                      count is written in a Users column, since the table's
                      own N may count another unit

    Every row opens with the series label, its diagnosis groups, and Drawn
    (1 when the series has enough users for its statistics, 0 when it is a
    count only), so the count is on the record and nothing is read as a
    result. Returns a tuple of tables in the order `build_tables` gives.
    """
    rows_per_table = None
    # The whole-number columns of each table, as its own builder types them.
    # A count-only series leaves such a column empty, which would turn the
    # column to decimals (16 written as 16.0); they are restored below.
    whole_number_columns = None
    for label, groups, frame, drawn in series_frames(frame_all_groups, series, user_column):
        head = {"Series": label, "Groups": " + ".join(groups), "Drawn": int(drawn)}
        if user_column is not None:
            head["Users"] = count_users(frame, user_column)
        if drawn:
            series_tables = build_tables(frame)
            series_rows = [table.to_dict("records") for table in series_tables]
            if whole_number_columns is None:
                whole_number_columns = [set() for _ in series_tables]
            for columns, table in zip(whole_number_columns, series_tables):
                columns.update(c for c in table.columns if pd.api.types.is_integer_dtype(table[c]))
        else:
            series_rows = build_count_rows(frame)
        if rows_per_table is None:
            rows_per_table = [[] for _ in series_rows]
        assert len(series_rows) == len(rows_per_table), "the two builders must give the same number of tables"
        for rows, new_rows in zip(rows_per_table, series_rows):
            rows.extend({**head, **row} for row in new_rows)
    tables = [pd.DataFrame(rows) for rows in rows_per_table]
    for table, columns in zip(tables, whole_number_columns or []):
        for column in columns:
            if pd.api.types.is_float_dtype(table[column]):
                table[column] = table[column].astype("Int64")
    return tuple(tables)
