#!/usr/bin/env python3
"""The issue checks: what STYLE.md section 3.3 item 3 asks to be verified before a Word file is issued.

Report tools plan, section 7.3 (guarantee G12). Run on every Word file before it is
published, by the render driver or by hand:

    python3 tools/report/verify_docx.py <docx> [--render-record <folder>] [--expect-author <label> ...]
        [--final-section landscape|portrait] [--allow-list <file>] [--expect-tables <n>] [--marks tracked|blue|none]

The groups of checks, in order:

    well-formed        every XML part parses
    revisions          every insertion and deletion is by an expected author; no revision id repeats
    no leftovers       no `{custom-style`, `](http`, or `{python}` in the text; no run still carries a mark style
    generated values   the CellValue runs equal the sidecar, one for one and in order (guarantee G3),
                       every value the sidecar records as bold for significance is bold in the file,
                       and every other numeral matches the allow-list
    tables             the number of tables equals the number in the kept markdown
                       and, in every column whose header names a p-value, a p-value is bold exactly when it
                       is below the significance level, declared a p-value or not
    captions           each table and figure caption is a paragraph of its own (no picture in it), its label
                       is bold, and whole-number labels run in order, a number repeating only as parts (i), (ii)
                       of one table or figure; a table's caption stands straight above its table and a
                       figure's straight below its picture
    comments           each comment is anchored once; each reply is threaded on its parent's last paragraph (G10)
    final section      the orientation the profile expects

Exit code 0 when every group passes and 1 when one fails. Only the body is read: headers,
footers, and footnotes are not checked. Standard library only, Python 3.9 syntax.
"""

import argparse
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from report import change_classes, docx_package, sidecar                    # noqa: E402
from report.cells import CELL_VALUE_STYLE                                   # noqa: E402
from report.postprocess_docx import PREVIOUS_VALUE_STYLE, leftover_mark_styles  # noqa: E402
from report.significance import SIGNIFICANCE_LEVEL, is_significant           # noqa: E402

# ---------------------------------------------------------------- constants

ALLOW_LIST_FILE = "allow_list.txt"          # the copy of the allow-list kept in a render record
ALLOW_LIST_REASON_SEPARATOR = "##"          # each line: <regular expression> ## <reason>
GENERATED_PLACEHOLDER = "￼"            # stands for a generated value when authored text is scanned
NUMERAL = re.compile(r"\d+(?:[.,]\d+)*")
HEADING_STYLE = re.compile(r"^Heading\d+$")
LEFTOVER_TEXTS = ("{custom-style", "](http", "{python}")   # unconverted marks, literal links, unevaluated calls
EXCERPT_LENGTH = 70
BOLD_RUN_PROPERTY = re.compile(r'<w:b(?:\s+w:val="(?:1|true|on)")?\s*/>')   # bold that is switched on, as pandoc and Word write it
BOLD_RECORD_COLUMN = "bold_significant"     # the sidecar column; a record written before 2026-12-04 does not have it
# A caption paragraph: "Table 12." or "Figure 3 (ii)." or "Table 8.7c." at the start, then its title.
CAPTION_PARAGRAPH = re.compile(r"^(Table|Figure) ([0-9]+(?:\.[0-9]+)?[a-z]?(?:-\w+)?)(?: \((i|ii|iii|iv|v|vi)\))?\.")
CAPTION_PARTS = ("i", "ii", "iii", "iv", "v", "vi")   # the parts of one table or figure that share its number
PICTURE_IN_PARAGRAPH = re.compile(r"<w:drawing\b|<w:pict\b")
# The header of a table column that holds p-values: "p", "p-value", "p (paired t)", "Shapiro p", "Wilcoxon p".
P_VALUE_COLUMN_HEADER = re.compile(r"(?:^|[^A-Za-z])[pP](?:[^A-Za-z]|$)")
TABLE_IN_DOCUMENT = re.compile(r"<w:tbl>.*?</w:tbl>", re.S)
TABLE_ROW = re.compile(r"<w:tr[ >].*?</w:tr>", re.S)
TABLE_CELL = re.compile(r"<w:tc>.*?</w:tc>", re.S)
DELETED_REVISION = re.compile(r"<w:del .*?</w:del>", re.S)
RUN_IN_CELL = re.compile(r"<w:r(?: [^>]*)?>.*?</w:r>", re.S)
TEXT_IN_RUN = re.compile(r"<w:t(?: [^>]*)?>([^<]*)</w:t>")


# ---------------------------------------------------------------- the allow-list


def read_allow_list(path):
    """The patterns a person may type a number under: a list of (compiled pattern, reason).

    One pattern per line as `<regular expression> ## <reason>`. A blank line or a line
    starting with '#' is skipped. A line with no reason is an error: every exemption says why.
    """
    patterns = []
    with open(path, encoding="utf-8") as handle:
        for number, line in enumerate(handle, 1):
            line = line.rstrip("\n")
            if not line.strip() or line.startswith("#"):
                continue
            expression, separator, reason = line.partition(ALLOW_LIST_REASON_SEPARATOR)
            if not separator or not reason.strip():
                raise ValueError("%s line %d: an allow-list line is '<regular expression> %s <reason>'" % (
                    path, number, ALLOW_LIST_REASON_SEPARATOR))
            patterns.append((re.compile(expression.strip()), reason.strip()))
    return patterns


def typed_numerals(text, allow_list):
    """The numerals of a text that no allow-list pattern covers."""
    covered = [False] * len(text)
    for pattern, _ in allow_list:
        for match in pattern.finditer(text):
            for position in range(match.start(), match.end()):
                covered[position] = True
    return [match.group(0) for match in NUMERAL.finditer(text) if not all(covered[match.start():match.end()])]


# ---------------------------------------------------------------- reading the generated values


def body_paragraphs_with_place(document_xml):
    """Every paragraph of the body with the index of its top-level block and its section heading."""
    heading = ""
    placed = []
    for index, block in enumerate(docx_package.body_blocks(document_xml)):
        if block.kind == "paragraph":
            if HEADING_STYLE.match(docx_package.paragraph_style(block.xml)):
                heading = docx_package.paragraph_text(block.xml)
            placed.append((block.xml, index, heading))
        else:
            for paragraph in re.findall(r"<w:p\b[^>]*>.*?</w:p>", block.xml, flags=re.S):
                placed.append((paragraph, index, heading))
    return placed


def styled_runs(document_xml, style):
    """The runs that carry one character style, in document order: a list of (text, block index, heading)."""
    found = []
    for paragraph, index, heading in body_paragraphs_with_place(document_xml):
        for run in docx_package.paragraph_runs(paragraph):
            if run.style == style:
                found.append((run.text, index, heading))
    return found


def match_values(runs, expected):
    """Pair each expected printed value with the consecutive runs that spell it.

    pandoc writes a value that holds a space as several runs, so a value consumes runs
    until their text equals it. Returns (places, problem): `places` is one (block index,
    section heading) per expected value, and `problem` is None or the first mismatch.
    """
    places = []
    position = 0
    for number, value in enumerate(expected, 1):
        if value == "":
            places.append((places[-1] if places else ("", "")))
            continue
        collected, start = "", position
        while position < len(runs) and len(collected) < len(value):
            collected += runs[position][0]
            position += 1
        if collected != value:
            found = collected if start < len(runs) else "(no more generated runs)"
            return places, "value %d: the code printed %r and the document holds %r" % (number, value, found)
        places.append((runs[start][1], runs[start][2]))
    if position != len(runs):
        return places, "the document holds %d generated run(s) beyond the %d values the code printed, starting %r" % (
            len(runs) - position, len(expected), runs[position][0])
    return places, None


def locate_generated_values(document_xml, cells_rows):
    """The (block index, section heading) of each sidecar row, and the first mismatch if any."""
    return match_values(styled_runs(document_xml, CELL_VALUE_STYLE), [row["printed"] for row in cells_rows])


def values_recorded_bold_and_not_bold(document_xml, cells_rows):
    """The values the sidecar records as bold for significance whose runs in the Word file are not bold.

    Read only after the generated runs were found to equal the sidecar, so each value
    consumes its runs as match_values pairs them. A run of spaces inside a value is not
    asked to be bold. A sidecar without the column asks for nothing.
    """
    runs = []
    for paragraph, _, _ in body_paragraphs_with_place(document_xml):
        for run in docx_package.paragraph_runs(paragraph):
            if run.style == CELL_VALUE_STYLE:
                runs.append((run.text, bool(BOLD_RUN_PROPERTY.search(run.xml))))
    problems, position = [], 0
    for number, row in enumerate(cells_rows, 1):
        value, collected, start = row["printed"], "", position
        while value and position < len(runs) and len(collected) < len(value):
            collected += runs[position][0]
            position += 1
        if row.get(BOLD_RECORD_COLUMN) and not all(is_bold for text, is_bold in runs[start:position] if text.strip()):
            problems.append("value %d: the code printed %r bold for significance and the document holds it without bold" % (number, value))
    return problems


def authored_texts(document_xml):
    """The text a person typed, paragraph by paragraph, with every generated value replaced by a placeholder.

    Read with every revision accepted, so deleted text is not scanned.
    """
    texts = []
    for paragraph, index, heading in body_paragraphs_with_place(document_xml):
        pieces = []
        for run in docx_package.paragraph_runs(paragraph):
            if run.revision == "del":
                continue
            pieces.append(GENERATED_PLACEHOLDER if run.style == CELL_VALUE_STYLE else run.text)
        texts.append(("".join(pieces), index, heading))
    return texts


# ---------------------------------------------------------------- the groups of checks


def check_well_formed(package):
    return docx_package.malformed_parts(package)


def check_revisions(document_xml, expected_authors):
    problems = []
    found = docx_package.revisions(document_xml)
    if expected_authors is not None:
        unexpected = sorted({revision["author"] for revision in found} - set(expected_authors))
        if unexpected:
            problems.append("revisions by unexpected authors: %s (expected: %s)" % (
                "; ".join(unexpected), "; ".join(sorted(expected_authors)) or "none"))
    identifiers = [revision["id"] for revision in found]
    repeated = sorted({identifier for identifier in identifiers if identifiers.count(identifier) > 1})
    if repeated:
        problems.append("revision ids repeat: %s" % ", ".join(repeated[:10]))
    return problems


def check_no_leftovers(document_xml, marks):
    problems = []
    for paragraph, index, _ in body_paragraphs_with_place(document_xml):
        text = docx_package.paragraph_text(paragraph, docx_package.VIEW_ALL)
        for leftover in LEFTOVER_TEXTS:
            if leftover in text:
                problems.append("block %d holds the literal text %r: %r" % (index, leftover, text[:EXCERPT_LENGTH]))
    if marks != "blue":
        styles = leftover_mark_styles(document_xml)
        if styles:
            problems.append("runs still carry mark styles: %s" % ", ".join(styles))
    return problems


def check_generated_values(document_xml, cells_rows, allow_list):
    problems = []
    if cells_rows is not None:
        _, problem = locate_generated_values(document_xml, cells_rows)
        if problem:
            problems.append(problem)
        else:
            problems.extend(values_recorded_bold_and_not_bold(document_xml, cells_rows))
        # Only a change that needs attention is tracked, so only its previous value is in the file.
        # A value inside a draft change mark carries no flag of its own (cells.py: the mark is the
        # change the reader accepts or rejects), so its previous value is not in the file either.
        flagged = [row["previous_printed"] for row in cells_rows
                   if row.get("previous_printed") and row["previous_printed"] != row["printed"]
                   and change_classes.is_tracked(row.get("change_class", ""))
                   and not row.get("enclosing_mark")]
        _, problem = match_values(styled_runs(document_xml, PREVIOUS_VALUE_STYLE), flagged)
        if problem:
            problems.append("previous values: " + problem)
    if allow_list is not None:
        for text, index, heading in authored_texts(document_xml):
            for numeral in typed_numerals(text, allow_list):
                problems.append("typed number %r in block %d (%s): %r" % (
                    numeral, index, heading or "before the first heading", text.replace(GENERATED_PLACEHOLDER, "…")[:EXCERPT_LENGTH]))
    return problems


def count_tables(document_xml):
    return len(re.findall(r"<w:tbl>|<w:tbl\s", document_xml))


def check_tables(document_xml, expected_tables):
    found = count_tables(document_xml)
    if expected_tables is not None and found != expected_tables:
        return ["the document holds %d table(s) and %d were expected (a generated table that renders as a paragraph?)" % (
            found, expected_tables)]
    return []


def _cell_text_and_bold(cell_xml):
    """The text of one table cell as the reader sees it (deleted revisions left out), and whether every run that
    holds text is bold."""
    kept = DELETED_REVISION.sub("", cell_xml)
    runs = [(("".join(TEXT_IN_RUN.findall(run))), bool(BOLD_RUN_PROPERTY.search(run))) for run in RUN_IN_CELL.findall(kept)]
    runs = [(text, is_bold) for text, is_bold in runs if text.strip()]
    text = "".join(text for text, _ in runs).replace("&lt;", "<").replace("&gt;", ">").replace("&amp;", "&").strip()
    return text, bool(runs) and all(is_bold for _, is_bold in runs)


def check_p_value_columns(document_xml, cells_rows):
    """Every p-value in a p-value column of a table is judged for bold, whether or not its cell was declared a p-value.

    MC, 2026-12-11: "not bolded - please review whole document and make that part of the report generation
    process". The bold of a declared p-value is already checked against the render record. This check reads the
    document itself, so it also finds the p-value a section printed as plain text: a cell in a column whose
    header names a p-value, whose whole text is a p-value below the default level, and that is not bold. Such a
    cell passes only when the render record holds a declared p-value of the same printed text that was judged
    not significant at the level its own table passed. A bold cell whose text is a p-value at or above the
    default level is reported the same way unless the record holds a declared p-value of that text judged
    significant.
    """
    declared = {}
    for row in cells_rows or []:
        if row.get("value_kind") == "p_value":
            declared.setdefault(row["printed"], set()).add(bool(row.get(BOLD_RECORD_COLUMN)))
    problems = []
    for table_number, table in enumerate(TABLE_IN_DOCUMENT.findall(document_xml), 1):
        rows = [TABLE_CELL.findall(row) for row in TABLE_ROW.findall(table)]
        if len(rows) < 2:
            continue
        headers = [_cell_text_and_bold(cell)[0] for cell in rows[0]]
        p_columns = [index for index, header in enumerate(headers) if P_VALUE_COLUMN_HEADER.search(header)]
        for row in rows[1:]:
            for index in p_columns:
                if index >= len(row):
                    continue
                text, is_bold = _cell_text_and_bold(row[index])
                as_written = text.replace("−", "-")
                if not as_written or not (is_significant(as_written, SIGNIFICANCE_LEVEL) or is_significant(as_written, 1 - 1e-12)):
                    continue                      # not a p-value this check can read
                below = is_significant(as_written, SIGNIFICANCE_LEVEL)
                if below == is_bold or (not below) in declared.get(text, ()):
                    continue
                problems.append("table %d, column %r, row %r: the p-value %r is %s" % (
                    table_number, headers[index], _cell_text_and_bold(row[0])[0][:EXCERPT_LENGTH], text,
                    "below the significance level and not bold (is its cell declared a p-value?)" if below
                    else "bold and not below the significance level"))
    return problems


def check_comments(package):
    problems = []
    found = docx_package.comments(package)
    last_paragraph_ids = {comment["paragraph_ids"][-1] for comment in found if comment["paragraph_ids"]}
    for comment in found:
        anchors = (comment["range_starts"], comment["range_ends"], comment["references"])
        if anchors != (1, 1, 1):
            problems.append("comment %s is anchored %d/%d/%d times (range start/range end/reference), not once" % ((comment["id"],) + anchors))
        parent = comment["parent_paragraph_id"]
        if parent and parent not in last_paragraph_ids:
            problems.append("reply %s is threaded on paragraph id %s, which is not the last paragraph of any comment" % (comment["id"], parent))
    return problems


def check_final_section(document_xml, expected_orientation):
    found = docx_package.final_section_orientation(document_xml)
    if expected_orientation is not None and found != expected_orientation:
        return ["the final section is %s and %s was expected" % (found, expected_orientation)]
    return []


_BODY_BLOCK = re.compile(r"<w:tbl>.*?</w:tbl>|<w:p\b[^>]*>.*?</w:p>", re.S)


def check_caption_places(document_xml):
    """A table's caption stands straight above its table and a figure's straight below its picture.

    Reads the tables and paragraphs of the body in order, with the revisions accepted (STYLE.md
    section 3.2; MC, 2026-12-08). One place for every caption lets a reader tell which caption
    belongs to which picture where figures follow one another."""
    problems = []
    blocks = _BODY_BLOCK.findall(document_xml[document_xml.index("<w:body>"):])

    def caption(block):
        if block.startswith("<w:tbl>"):
            return None
        text = "".join(run.text for run in docx_package.paragraph_runs(block) if run.revision != "del")
        return CAPTION_PARAGRAPH.match(text.lstrip())

    for index, block in enumerate(blocks):
        match = caption(block)
        if not match:
            continue
        name = "%s %s" % (match.group(1), match.group(2))
        if match.group(1) == "Table" and not (index + 1 < len(blocks) and blocks[index + 1].startswith("<w:tbl>")):
            problems.append("the caption of %s does not stand straight above a table" % name)
        if match.group(1) == "Figure" and not (index > 0 and not blocks[index - 1].startswith("<w:tbl>")
                                                and PICTURE_IN_PARAGRAPH.search(blocks[index - 1])):
            problems.append("the caption of %s does not stand straight below a picture" % name)
    return problems


def check_captions(document_xml):
    """Every table and figure caption is a paragraph of its own with a bold label, and the numbers run in order.

    Reads every paragraph of the body as it stands with the revisions accepted. A caption is a
    paragraph that opens with "Table" or "Figure", a label, and a full stop. Three rules:
    the caption does not share its paragraph with a picture; the label, up to its full stop, is
    bold; and whole-number labels of each kind run 1, 2, 3 in document order, where one number
    may repeat only as the parts (i), (ii), ... of one table or figure. A label that is not a
    whole number (a report that keeps its plan's labels, "Table 8.7c") is not put in sequence,
    and must not appear on two captions."""
    problems = []
    last_number = {"Table": 0, "Figure": 0}
    last_part = {"Table": 0, "Figure": 0}
    seen_labels = set()
    for paragraph in docx_package.all_paragraphs(document_xml):
        runs = [run for run in docx_package.paragraph_runs(paragraph) if run.revision != "del"]
        text = "".join(run.text for run in runs)
        match = CAPTION_PARAGRAPH.match(text.lstrip())
        if not match:
            continue
        kind, label, part = match.groups()
        shown = match.group(0)
        if PICTURE_IN_PARAGRAPH.search(paragraph):
            problems.append("the caption %r shares its paragraph with a picture; a caption is a paragraph of its own" % shown)
        label_end = len(text) - len(text.lstrip()) + match.end()
        position, label_is_bold = 0, True
        for run in runs:
            if position < label_end and run.text.strip() and not BOLD_RUN_PROPERTY.search(run.xml):
                label_is_bold = False
            position += len(run.text)
        if not label_is_bold:
            problems.append("the label of the caption %r is not bold" % shown)
        part_number = CAPTION_PARTS.index(part) + 1 if part else 0
        if label.isdigit():
            number = int(label)
            next_part_of_the_same = number == last_number[kind] and part_number == last_part[kind] + 1 and part_number > 1
            next_number = number == last_number[kind] + 1 and part_number in (0, 1)
            if not (next_part_of_the_same or next_number):
                before = "%s %d%s" % (kind, last_number[kind], " (%s)" % CAPTION_PARTS[last_part[kind] - 1] if last_part[kind] else "")
                problems.append("the caption %r follows %s; the %ss are not numbered in order" % (shown, before if last_number[kind] else "no earlier " + kind.lower(), kind.lower()))
            last_number[kind], last_part[kind] = number, part_number
        else:
            if (kind, label, part) in seen_labels:
                problems.append("the caption label %r is on more than one caption" % shown)
            seen_labels.add((kind, label, part))
    return problems


def verify(docx_path, render_record=None, expected_authors=None, final_section=None, allow_list_path=None,
           expected_tables=None, marks="tracked"):
    """Run every group of checks; returns a list of (group name, list of problems)."""
    package = docx_package.DocxPackage(docx_path)
    document_xml = package.text(docx_package.DOCUMENT_PART)
    cells_rows = None
    if render_record is not None:
        cells_rows = sidecar.read_csv(os.path.join(render_record, sidecar.CELLS_FILE))
        manifest = sidecar.read_manifest(render_record)
        if expected_authors is None:
            expected_authors = manifest.get("revision_authors", [])
        if expected_tables is None:
            expected_tables = manifest.get("tables_in_kept_markdown")
        if final_section is None:
            final_section = manifest.get("final_section")
        if allow_list_path is None and os.path.exists(os.path.join(render_record, ALLOW_LIST_FILE)):
            allow_list_path = os.path.join(render_record, ALLOW_LIST_FILE)
    allow_list = read_allow_list(allow_list_path) if allow_list_path else None
    return [
        ("well-formed", check_well_formed(package)),
        ("revisions", check_revisions(document_xml, expected_authors)),
        ("no leftovers", check_no_leftovers(document_xml, marks)),
        ("generated values", check_generated_values(document_xml, cells_rows, allow_list)),
        ("tables", check_tables(document_xml, expected_tables) + check_p_value_columns(document_xml, cells_rows)),
        ("captions", check_captions(document_xml) + check_caption_places(document_xml)),
        ("comments", check_comments(package)),
        ("final section", check_final_section(document_xml, final_section)),
    ]


def report(results, stream=sys.stdout):
    """Print one line per group and each problem beneath it; returns True when every group passed."""
    passed = True
    for group, problems in results:
        stream.write("  %-4s %s\n" % ("ok" if not problems else "FAIL", group))
        for problem in problems[:20]:
            stream.write("         %s\n" % problem)
        if len(problems) > 20:
            stream.write("         ... and %d more\n" % (len(problems) - 20))
        passed = passed and not problems
    return passed


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("docx")
    parser.add_argument("--render-record", help="the <stem>.render folder: its sidecar, manifest, and allow-list are read")
    parser.add_argument("--expect-author", action="append", help="an author label a revision may carry (repeatable)")
    parser.add_argument("--final-section", choices=("landscape", "portrait"))
    parser.add_argument("--allow-list", help="the file of numbers a person may type, one pattern and reason per line")
    parser.add_argument("--expect-tables", type=int)
    parser.add_argument("--marks", choices=("tracked", "blue", "none"), default="tracked")
    arguments = parser.parse_args(argv)
    results = verify(arguments.docx, arguments.render_record, arguments.expect_author, arguments.final_section,
                     arguments.allow_list, arguments.expect_tables, arguments.marks)
    print("verify %s" % arguments.docx)
    sys.exit(0 if report(results) else 1)


if __name__ == "__main__":
    main()
