"""Bold for a significant p-value in a table (house style, MC, 2026-12-04; STYLE.md section 3.2).

What is judged (the raw value, strictly below the level), where the bold goes (a table
cell, or a whole row on request, and never a sentence), what it composes with (the change
flags, a withheld value, bold the author typed), what the Word file then holds (w:b on the
runs of the cell, in every profile), and what the sidecar records. test_live_render.py
repeats the Word part through Quarto. Every value is invented.
"""

import os
import re

from report_test_helpers import (build_docx, document_xml, paragraph, raises, run, run_tests, start_report_in, table,
                                 temporary_folder, write_file)

from report import cells, change_classes, docx_package, errors, profiles, sidecar, significance, source_map, verify_docx
from report.postprocess_docx import postprocess

# Two tests per outcome, as a paired t-test and a Wilcoxon test would give. The values sit below,
# at, and above the level; one rounds to the level when printed; one row is withheld.
TESTS_A = """outcome,difference,p_t,p_w,p_text
below,1.20,0.0400,0.00000032,p=0.012
at,0.90,0.05,0.0612,<0.001
rounds to the level,0.80,0.0499996,0.0500004,N/A
above,0.40,0.2000,0.0450,p>0.05
withheld,,,,
"""
TESTS_B = TESTS_A.replace("below,1.20,0.0400", "below,1.25,0.0100").replace("above,0.40,0.2000", "above,0.70,0.0120")
COLUMNS = [("Difference", "difference", "signed:2", {"null": 0}), ("p (paired t-test)", "p_t", "p"), ("p (Wilcoxon)", "p_w", "p_scientific")]
VALUE = '[%s]{custom-style="CellValue"}'
BOLD_VALUE = "**" + VALUE + "**"


def _started(folder, content=TESTS_A, name="a", compare_to=None):
    root = os.path.join(folder, name, "data")
    write_file(os.path.join(root, "tests.csv"), content)
    log = start_report_in(root, compare_to)
    cells.source("tests.csv", keys="outcome", alias="tests")
    return log


def _body_rows(markdown):
    """The body rows of a printed table as lists of cells, the row label first."""
    return [[cell.strip() for cell in line.strip().strip("|").split(" | ")] for line in markdown.splitlines()[2:]]


def _write_sidecar(folder, name, log, columns=sidecar.CELLS_COLUMNS):
    rows = sidecar.cells_rows_from_log(sidecar.read_log(log))
    path = os.path.join(folder, name, sidecar.CELLS_FILE)
    sidecar.write_csv(path, columns, rows)
    return path, rows


# ---------------------------------------------------------------- what is significant


def test_a_p_value_is_significant_strictly_below_the_level():
    assert significance.SIGNIFICANCE_LEVEL == 0.05 and change_classes.SIGNIFICANCE_LEVEL is significance.SIGNIFICANCE_LEVEL
    assert significance.is_significant("0.0499") and significance.is_significant("0") and significance.is_significant("3.2e-07")
    assert not significance.is_significant("0.05"), "at the level is not below it"
    assert not significance.is_significant("0.0500") and not significance.is_significant("0.051") and not significance.is_significant("1")


def test_a_missing_or_unreadable_p_value_is_not_significant():
    for raw in ("", "   ", None, "N/A", "NA", "NS", "nan", "not estimable", "—", "0.01*", "p>0.05", ">0.99", "-0.01", "−0.01"):
        assert not significance.is_significant(raw), raw


def test_a_p_value_a_file_holds_as_text_is_judged_by_its_number():
    # A file of record may hold "p=0.012", or only a bound such as "<0.001".
    assert significance.is_significant("p=0.012") and significance.is_significant("p = 0.012") and not significance.is_significant("p=0.05")
    assert significance.is_significant("<0.001") and significance.is_significant("p<0.001") and significance.is_significant("p < 0.05")
    assert not significance.is_significant("<0.1"), "a bound above the level does not say the value is below the level"
    assert significance.is_significant("<0.01", level=0.01) and not significance.is_significant("<0.05", level=0.01)


def test_a_p_value_in_printed_scientific_form_is_judged_by_its_number():
    assert significance.is_significant("1.93×10⁻¹¹") and significance.is_significant("p = 6.33 × 10⁻¹²")
    assert significance.is_significant("4.9×10⁻²") and not significance.is_significant("5×10⁻²")
    assert not significance.is_significant("1.2×10⁰") and not significance.is_significant("3×10")
    assert significance.is_significant("1.93e-11") and significance.is_significant("p = 6.33e-12") and not significance.is_significant("5e-02")


def test_the_level_is_a_number_between_zero_and_one():
    assert significance.check_level(0.01) == 0.01
    for level in (0, 1, 5, -0.05, "0.05", True, None):
        raises(significance.SignificanceLevelError, "strictly between 0 and 1", lambda level=level: significance.check_level(level))


# ---------------------------------------------------------------- tables


def test_each_p_value_cell_is_judged_alone_on_its_raw_value():
    with temporary_folder() as folder:
        log = _started(folder)
        rows = _body_rows(cells.table("Table 1", "tests", rows="all", columns=COLUMNS, row_header="Outcome", missing="—").markdown)
        assert rows[0] == ["below", VALUE % "+1.20", BOLD_VALUE % "0.040", BOLD_VALUE % "3.20e-07"], rows[0]
        assert rows[1] == ["at", VALUE % "+0.90", VALUE % "0.050", VALUE % "0.061"], "a value at the level is not bold"
        # Both print as 0.050. The raw value decides: one is under the level and one is over it.
        assert rows[2] == ["rounds to the level", VALUE % "+0.80", BOLD_VALUE % "0.050", VALUE % "0.050"], rows[2]
        assert rows[3] == ["above", VALUE % "+0.40", VALUE % "0.200", BOLD_VALUE % "0.045"], "two p-value columns, each cell judged alone"
        assert rows[4] == ["withheld", VALUE % "—", VALUE % "—", VALUE % "—"], "a withheld p-value is not significant"
        recorded = sidecar.cells_rows_from_log(sidecar.read_log(log))
        assert [row["bold_significant"] for row in recorded] == ["", "cell", "cell", "", "", "", "", "cell", "", "", "", "cell", "", "", ""]
        assert sidecar.CELLS_COLUMNS[-1] == "bold_significant" and {row["alpha"] for row in recorded if row["value_kind"] == "p_value"} == {0.05}


def test_a_value_printed_below_the_floor_is_judged_from_the_raw_number():
    with temporary_folder() as folder:
        root = os.path.join(folder, "data")
        write_file(os.path.join(root, "small.csv"), "outcome,p\nfirst,0.0000004\nsecond,0.0009\n")
        start_report_in(root)
        cells.source("small.csv", keys="outcome", alias="small")
        columns = [("p", "p", "p")]
        assert [row[1] for row in _body_rows(cells.table("Table 1", "small", rows="all", columns=columns).markdown)] == \
            ["**[\\<0.001]{custom-style=\"CellValue\"}**"] * 2
        # At a level under the house floor of 0.001 the two values print alike and only one is significant.
        strict = _body_rows(cells.table("Table 2", "small", rows="all", columns=columns, significance_level=0.00001).markdown)
        assert [row[1] for row in strict] == ["**[\\<0.001]{custom-style=\"CellValue\"}**", "[\\<0.001]{custom-style=\"CellValue\"}"], strict


def test_a_p_value_column_declared_by_kind_is_judged_too():
    with temporary_folder() as folder:
        _started(folder)
        columns = [("p as text", "p_text", "verbatim", {"kind": "p_value"}), ("Not declared", "p_text", "verbatim")]
        rows = _body_rows(cells.table("Table 1", "tests", rows="all", columns=columns, missing="—").markdown)
        assert [row[1].startswith("**") for row in rows] == [True, True, False, False, False], "p=0.012, <0.001, N/A, p>0.05, withheld"
        assert not any(row[2].startswith("**") for row in rows), "a column that is not declared as a p-value is never judged"


def test_row_emphasis_makes_every_cell_of_a_significant_row_bold():
    with temporary_folder() as folder:
        log = _started(folder)
        markdown = cells.table("Table 1", "tests", rows="all", columns=COLUMNS, row_header="Outcome", missing="—",
                               bold_rows="p (paired t-test)").markdown
        rows = _body_rows(markdown)
        assert markdown.splitlines()[0] == "| Outcome | Difference | p (paired t-test) | p (Wilcoxon) |", "the header row is unchanged"
        assert rows[0] == ["**below**", BOLD_VALUE % "+1.20", BOLD_VALUE % "0.040", BOLD_VALUE % "3.20e-07"], rows[0]
        assert rows[1] == ["at", VALUE % "+0.90", VALUE % "0.050", VALUE % "0.061"]
        # The row is not emphasised (its paired t-test is not significant) and its Wilcoxon cell is still bold on its own.
        assert rows[3] == ["above", VALUE % "+0.40", VALUE % "0.200", BOLD_VALUE % "0.045"], rows[3]
        recorded = sidecar.cells_rows_from_log(sidecar.read_log(log))
        assert [row["bold_significant"] for row in recorded[:3]] == ["row", "cell", "cell"]
        by_source_column = cells.table("Table 1", "tests", rows="all", columns=COLUMNS, row_header="Outcome", missing="—", bold_rows="p_t").markdown
        assert by_source_column == markdown, "the column is named by its header or by its source column"
        assert "****" not in markdown


def test_row_emphasis_leaves_a_withheld_value_plain_and_names_one_p_value_column():
    with temporary_folder() as folder:
        root = os.path.join(folder, "data")
        write_file(os.path.join(root, "partial.csv"), "outcome,mean,p\nfirst,,0.0100\n")
        start_report_in(root)
        cells.source("partial.csv", keys="outcome", alias="partial")
        columns = [("Mean", "mean", "decimal:1"), ("p", "p", "p"), ("p again", "p", "p_scientific")]
        rows = _body_rows(cells.table("Table 1", "partial", rows="all", columns=columns, missing="—", bold_rows="p again").markdown)
        assert rows[0] == ["**first**", VALUE % "—", BOLD_VALUE % "0.010", BOLD_VALUE % "0.010"], "the placeholder of a withheld value is never bold"
        table_with = lambda **options: cells.table("Table 1", "partial", rows="all", columns=columns, missing="—", **options)   # noqa: E731
        raises(errors.CellReferenceError, "neither a header nor a source column", lambda: table_with(bold_rows="q"))
        raises(errors.CellReferenceError, "not a p-value column", lambda: table_with(bold_rows="Mean"))
        raises(errors.CellReferenceError, "fits 2 p-value columns", lambda: table_with(bold_rows="p"))
        raises(errors.CellReferenceError, "asks for no bold", lambda: table_with(bold_rows="p again", bold_significant=False))
        raises(errors.CellReferenceError, "strictly between 0 and 1", lambda: table_with(significance_level=5))


def test_the_off_switch_prints_a_table_with_no_bold():
    with temporary_folder() as folder:
        log = _started(folder)
        markdown = cells.table("Table 1", "tests", rows="all", columns=COLUMNS, row_header="Outcome", missing="—", bold_significant=False).markdown
        assert "**" not in markdown
        assert {row["bold_significant"] for row in sidecar.cells_rows_from_log(sidecar.read_log(log))} == {""}


def test_a_table_takes_its_own_level_and_a_column_its_own():
    with temporary_folder() as folder:
        log = _started(folder)
        rows = _body_rows(cells.table("Table 1", "tests", rows="all", columns=COLUMNS, missing="—", significance_level=0.01).markdown)
        assert [(row[2].startswith("**"), row[3].startswith("**")) for row in rows] == \
            [(False, True), (False, False), (False, False), (False, False), (False, False)], "only the Wilcoxon value of the first row is below 0.01"
        assert {row["alpha"] for row in sidecar.cells_rows_from_log(sidecar.read_log(log)) if row["value_kind"] == "p_value"} == {0.01}
        own = [("p (paired t-test)", "p_t", "p", {"alpha": 0.10}), ("p (Wilcoxon)", "p_w", "p")]
        rows = _body_rows(cells.table("Table 2", "tests", rows="all", columns=own, missing="—", significance_level=0.01).markdown)
        assert [row[1].startswith("**") for row in rows] == [True, True, True, False, False], "the column's own alpha wins over the table's level"
        assert [row[2].startswith("**") for row in rows] == [True, False, False, False, False]


# ---------------------------------------------------------------- sentences, and pipe tables typed in the source


def test_a_reference_in_a_sentence_is_never_bold():
    with temporary_folder() as folder:
        log = _started(folder)
        assert cells.cell("tests", "below", "p_t", "p").markdown == VALUE % "0.040"
        assert cells.cell("tests", "below", "p_w", "p_scientific", alpha=0.5).markdown == VALUE % "3.20e-07"
        assert [row["bold_significant"] for row in sidecar.cells_rows_from_log(sidecar.read_log(log))] == ["", ""]


def test_a_reference_in_a_typed_table_row_is_bold_when_its_p_value_is_significant():
    with temporary_folder() as folder:
        log = _started(folder)
        assert cells.cell("tests", "below", "p_t", "p", _in_table_row=True).markdown == BOLD_VALUE % "0.040"
        assert cells.cell("tests", "at", "p_t", "p", _in_table_row=True).markdown == VALUE % "0.050"
        assert cells.cell("tests", "below", "difference", "signed:2", _in_table_row=True).markdown == VALUE % "+1.20", "only a p-value is judged"
        assert cells.cell("tests", "below", "p_t", "p", alpha=0.01, _in_table_row=True).markdown == VALUE % "0.040", "alpha= is the level"
        assert cells.cell("tests", "below", "p_t", "p", bold_significant=False, _in_table_row=True).markdown == VALUE % "0.040"
        assert cells.cell("tests", "below", "p_text", "text", kind="p_value", _in_table_row=True).markdown == BOLD_VALUE % "p=0.012"
        raises(errors.MissingValue, "is empty", lambda: cells.cell("tests", "withheld", "p_t", "p", _in_table_row=True))
        assert cells.cell("tests", "withheld", "p_t", "p", missing="—", _in_table_row=True).markdown == VALUE % "—"
        assert [row["bold_significant"] for row in sidecar.cells_rows_from_log(sidecar.read_log(log))] == ["cell", "", "", "", "", "cell", ""]


def test_the_driver_tells_a_reference_it_is_in_a_table_row_and_only_there():
    call = '`{python} cell("tests", "below", "p_t", "p")`'
    told = '`{python} cell("tests", "below", "p_t", "p", _in_table_row=True)`'
    source = "\n".join([
        "---", "title: x", "---", "",
        "A sentence with %s in it." % call, "",
        "| Outcome | p |", "|---|---|", "| below | %s |" % call, "| **total** | **%s** |" % call,
        "| in a mark | [%s]{custom-style=\"Changed2\"} |" % call.replace(")`", ', _enclosing_mark="Changed2")`'), "",
        "| a line that starts with a pipe and is no table, %s |" % call, "",
        "```", "| Outcome | p |", "|---|---|", "| below | %s |" % call, "```", ""])
    rewritten = source_map.tell_references_their_table_row(source).split("\n")
    assert rewritten[4] == "A sentence with %s in it." % call
    assert rewritten[8] == "| below | %s |" % told
    assert rewritten[9] == "| **total** | **%s** |" % call, "bold the author typed is not written twice"
    assert rewritten[10].count('_enclosing_mark="Changed2", _in_table_row=True)`') == 1
    assert rewritten[12].count("_in_table_row") == 0 and rewritten[16].count("_in_table_row") == 0
    assert source_map.check_inline_expression(told[len("`{python} "):-1]) is None, "the rewritten call is still one call with literal arguments"


# ---------------------------------------------------------------- with the change flags


def test_a_changed_and_significant_value_is_flagged_and_bold():
    with temporary_folder() as folder:
        log = _started(folder)
        cells.table("Table 1", "tests", rows="all", columns=COLUMNS, row_header="Outcome", missing="—")
        previous, _ = _write_sidecar(folder, "a", log)
        log = _started(folder, TESTS_B, "b", compare_to=previous)
        rows = _body_rows(cells.table("Table 1", "tests", rows="all", columns=COLUMNS, row_header="Outcome", missing="—", bold_rows="p_t").markdown)
        # Significant before and now: the new value in the colour of its class, and bold.
        assert rows[0][2] == '**[0.010]{custom-style="FlagNewSmallChange"}**', rows[0][2]
        # Not significant before and significant now: the previous value shown deleted and plain, the new value bold.
        assert rows[3][2] == '[0.200]{custom-style="FlagOldPValueCrossing"}**[0.012]{custom-style="FlagNewPValueCrossing"}**', rows[3][2]
        assert rows[3][0] == "**above**", "the row is emphasised on the new p-value"
        assert rows[3][1] == '[+0.40]{custom-style="FlagOldLargeChange"}**[+0.70]{custom-style="FlagNewLargeChange"}**', rows[3][1]
        recorded = sidecar.cells_rows_from_log(sidecar.read_log(log))
        assert (recorded[10]["change_class"], recorded[10]["bold_significant"]) == (change_classes.P_VALUE_CROSSING, "cell")
        assert not any("****" in cell for row in rows for cell in row)


def test_a_new_row_label_is_bold_in_an_emphasised_row_and_a_gone_row_is_never_bold():
    with temporary_folder() as folder:
        log = _started(folder, TESTS_A.replace("below,1.20,0.0400,0.00000032,p=0.012\n", ""))
        cells.table("Table 1", "tests", rows="all", columns=COLUMNS, missing="—", bold_rows="p_t")
        previous, _ = _write_sidecar(folder, "a", log)
        _started(folder, TESTS_A.replace("rounds to the level,0.80,0.0499996,0.0500004,N/A\n", ""), "b", compare_to=previous)
        lines = cells.table("Table 1", "tests", rows="all", columns=COLUMNS, missing="—", bold_rows="p_t").markdown.splitlines()
        assert lines[2].startswith('| **[below]{custom-style="FlagNewRow"}** | **[+1.20]{custom-style="FlagNewNew"}** |'), lines[2]
        assert lines[-1].startswith('| [rounds to the level]{custom-style="FlagOldGoneRow"} |') and "**" not in lines[-1], lines[-1]


def test_a_render_record_without_the_bold_column_still_compares():
    with temporary_folder() as folder:
        log = _started(folder)
        cells.table("Table 1", "tests", rows="all", columns=COLUMNS, missing="—")
        older_columns = tuple(column for column in sidecar.CELLS_COLUMNS if column != "bold_significant")
        previous, _ = _write_sidecar(folder, "a", log, columns=older_columns)
        assert "bold_significant" not in sidecar.read_csv(previous)[0], "the fixture is a record as the tools wrote it before 2026-12-04"
        log = _started(folder, TESTS_B, "b", compare_to=previous)
        rows = _body_rows(cells.table("Table 1", "tests", rows="all", columns=COLUMNS, missing="—").markdown)
        assert rows[0][2] == '**[0.010]{custom-style="FlagNewSmallChange"}**' and rows[1][2] == VALUE % "0.050"
        _, recorded = _write_sidecar(folder, "b", log)
        classes = [row["change_class"] for row in recorded]
        assert classes.count(change_classes.UNCHANGED) == 11 and classes.count(change_classes.P_VALUE_CROSSING) == 1, classes
        report = sidecar.changes_rows(recorded, previous)
        assert len(report) == 15 and report[0]["change_class"] == change_classes.P_VALUE_CROSSING and report[0]["old_printed"] == "0.200"
        # The issue checks read an older record too: it asks for no bold.
        document = build_docx(os.path.join(folder, "older.docx"), document_xml(paragraph(run("0.040", "CellValue"))))
        assert verify_docx.check_generated_values(docx_package.DocxPackage(document).text(docx_package.DOCUMENT_PART),
                                                  [{"printed": "0.040", "previous_printed": "", "change_class": ""}], None) == []


# ---------------------------------------------------------------- bold that is typed, and the marker


def test_bold_is_never_written_twice():
    assert significance.bold(VALUE % "0.040") == BOLD_VALUE % "0.040"
    assert significance.bold(BOLD_VALUE % "0.040") == BOLD_VALUE % "0.040"
    assert significance.bold("**[not in this vintage]**") == "**[not in this vintage]**", "a marker that is bold already keeps two asterisks"
    assert significance.bold("") == ""


def test_a_marker_printed_for_a_withheld_value_is_not_bold():
    # A document may print a marker such as "[not in this vintage]" where a vintage holds no value.
    with temporary_folder() as folder:
        _started(folder)
        rows = _body_rows(cells.table("Table 1", "tests", rows=[("withheld", "withheld"), ("below", "below")], columns=COLUMNS,
                                      missing="[not in this vintage]", bold_rows="p_t").markdown)
        assert rows[0] == ["withheld"] + [VALUE % "\\[not in this vintage\\]"] * 3, rows[0]
        assert rows[1][0] == "**below**", "a table of chosen rows is judged row by row like any other"


# ---------------------------------------------------------------- the Word file


def _document_with_bold_values(path):
    """A hand-built render as pandoc writes one: bold on the run of each value the Markdown wrapped in `**`."""
    sentence = paragraph("The first outcome had p = ", run("0.010", "FlagNewSmallChange"), ".")
    rows = [["Outcome", "Difference", "p"],
            [run("below", bold=True), run("+1.25", "CellValue", bold=True), run("0.010", "FlagNewSmallChange", bold=True)],
            ["above", run("+0.70", "CellValue"), run("0.200", "FlagOldPValueCrossing") + run("0.012", "FlagNewPValueCrossing", bold=True)],
            [run("new", "FlagNewRow", bold=True), run("0.001", "CellValueChanged2", bold=True), run("0.300", "CellValue")]]
    return build_docx(path, document_xml(sentence, table(rows)))


SIDECAR_OF_THE_BOLD_DOCUMENT = [
    {"printed": "0.010", "bold_significant": "", "previous_printed": "0.040", "change_class": change_classes.SMALL_CHANGE},
    {"printed": "+1.25", "bold_significant": "row", "previous_printed": "", "change_class": ""},
    {"printed": "0.010", "bold_significant": "cell", "previous_printed": "0.040", "change_class": change_classes.SMALL_CHANGE},
    {"printed": "+0.70", "bold_significant": "", "previous_printed": "", "change_class": ""},
    {"printed": "0.012", "bold_significant": "cell", "previous_printed": "0.200", "change_class": change_classes.P_VALUE_CROSSING},
    {"printed": "0.001", "bold_significant": "cell", "previous_printed": "", "change_class": ""},
    {"printed": "0.300", "bold_significant": "", "previous_printed": "", "change_class": ""},
]


def _runs_by_text(document):
    """{text: [run, ...]} over the sentence and the table of the hand-built document."""
    found = {}
    for paragraph_xml, _, _ in verify_docx.body_paragraphs_with_place(document):
        for found_run in docx_package.paragraph_runs(paragraph_xml):
            found.setdefault(found_run.text, []).append(found_run)
    return found


def test_the_word_file_holds_real_bold_on_the_runs_of_the_cell_in_every_profile():
    colour = lambda status: '<w:color w:val="%s" />' % change_classes.CHANGE_MARKS[status]["text_colour"]   # noqa: E731
    for profile in sorted(profiles.PROFILES):
        with temporary_folder() as folder:
            output = os.path.join(folder, "out.docx")
            postprocess(_document_with_bold_values(os.path.join(folder, "in.docx")), output, profile, marks=profiles.MARKS_TRACKED,
                        revision_date="2026-01-01T00:00:00Z", author="Example Author", vintage="vintage_b")
            document = docx_package.DocxPackage(output).text(docx_package.DOCUMENT_PART)
            runs = _runs_by_text(document)
            in_sentence, in_table = runs["0.010"]
            assert "<w:b />" not in in_sentence.xml and colour(change_classes.SMALL_CHANGE) in in_sentence.xml, "a sentence is never bold"
            # Coloured and bold on one run, the run properties in the order of the schema: style, bold, colour,
            # and then the table text size where the profile sets one.
            points = profiles.PROFILES[profile].get("table_text_points")
            size = '<w:sz w:val="%d" /><w:szCs w:val="%d" />' % (points * 2, points * 2) if points else ""
            assert '<w:rPr><w:rStyle w:val="CellValue" /><w:b /><w:bCs />%s%s</w:rPr>' % (colour(change_classes.SMALL_CHANGE), size) in in_table.xml, (profile, in_table.xml)
            crossing = runs["0.012"][0]
            assert crossing.revision == "ins" and '<w:rStyle w:val="CellValue" /><w:b /><w:bCs />%s' % colour(change_classes.P_VALUE_CROSSING) in crossing.xml
            assert runs["0.200"][0].revision == "del" and "<w:b />" not in runs["0.200"][0].xml, "the previous value is shown deleted and plain"
            assert '<w:rPr><w:b /><w:bCs />%s%s</w:rPr>' % (colour(change_classes.NEW), size) in runs["new"][0].xml, "a new row's label in an emphasised row"
            assert runs["0.001"][0].revision == "ins" and '<w:rStyle w:val="CellValue" /><w:b /><w:bCs />' in runs["0.001"][0].xml, "inside a draft insertion"
            assert "<w:b />" in runs["below"][0].xml and "<w:b />" in runs["+1.25"][0].xml and "<w:b />" not in runs["+0.70"][0].xml
            assert "<w:b />" not in runs["0.300"][0].xml
            assert verify_docx.values_recorded_bold_and_not_bold(document, SIDECAR_OF_THE_BOLD_DOCUMENT) == [], profile


def test_the_bold_stays_in_the_copy_issued_outside():
    with temporary_folder() as folder:
        output = os.path.join(folder, "out.docx")
        postprocess(_document_with_bold_values(os.path.join(folder, "in.docx")), output, "plan", revision_date="2026-01-01T00:00:00Z",
                    author="Example Author", vintage="vintage_b", issue=True)
        document = docx_package.DocxPackage(output).text(docx_package.DOCUMENT_PART)
        assert "CellValue" not in document and len(re.findall(r"<w:b />", document)) == 6, "--issue removes the style and keeps the bold"


def test_the_issue_checks_fail_when_a_value_recorded_bold_is_not_bold():
    with temporary_folder() as folder:
        plain = build_docx(os.path.join(folder, "plain.docx"), document_xml(table([["Outcome", "p"], ["below", run("0.040", "CellValue")]])))
        document = docx_package.DocxPackage(plain).text(docx_package.DOCUMENT_PART)
        row = {"printed": "0.040", "bold_significant": "cell", "previous_printed": "", "change_class": ""}
        problems = verify_docx.check_generated_values(document, [row], None)
        assert len(problems) == 1 and "without bold" in problems[0], problems
        assert verify_docx.check_generated_values(document, [dict(row, bold_significant="")], None) == []
        bold = build_docx(os.path.join(folder, "bold.docx"), document_xml(table([["Outcome", "p"], ["below", run("0.040", "CellValue", bold=True)]])))
        assert verify_docx.check_generated_values(docx_package.DocxPackage(bold).text(docx_package.DOCUMENT_PART), [row], None) == []


if __name__ == "__main__":
    run_tests([value for name, value in sorted(globals().items()) if name.startswith("test_")], "test_significance")
