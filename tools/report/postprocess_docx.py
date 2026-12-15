#!/usr/bin/env python3
"""Post-process a Quarto-rendered Word file for house style: one program, three profiles.

Report tools plan, section 7.1. Replaces the three Drive post-processors
(RFAI/postprocess_pln_docx.py, RFAI/postprocess_rfai_docx.py, and
IR-1006/postprocess_ir6b_docx.py), which stay where they are. On the same input each
profile writes the same `document.xml` and `styles.xml` as the script it replaces
(guarantee G11), except for the differences listed in README.md.

    python3 tools/report/postprocess_docx.py <input.docx> <output.docx> --profile plan|tables_landscape|report
        [--final-section portrait|landscape] [--marks tracked|blue|none]
        [--revision-date <ISO 8601 UTC>] [--author <label>] [--vintage <label>]
        [--table-layout-rules <json>] [--issue]

What every profile does: Arial throughout (Courier New for code styles), 10 pt body, black
bold headings at the sizes of HEADING_STYLES, an explicit page size on the final section, the
table layout of the profile, every picture at the text width of its section, and every caption
kept on the page of its table (below it) or its picture (above it).
What the marks become:

    Changed<N> / Deleted<N> runs   tracked insertions and deletions by "<author>, draft <N>"
                                    (--marks tracked), or blue text (--marks blue)
    Flag... runs (a data refresh)  the new value in the text colour of its class; for a class that
                                    needs attention, also a tracked change by "Data refresh <vintage>:
                                    <class>", the previous value deleted and the new value inserted
    bold on any of those runs      kept: a significant p-value in a table is bold in the Markdown
                                    (significance.py), pandoc writes w:b on its run, and every
                                    conversion below leaves it there, in every profile
    CellValue runs                 a character style with no formatting; --issue removes it

The input is never rewritten and no .bak file is written. Every step prints how many
elements it changed, and a step the profile requires that changes nothing is an error, so
a change in what pandoc writes fails loudly. Standard library only, Python 3.9 syntax.
"""

import argparse
import datetime
import html
import itertools
import json
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from report import change_classes, profiles                                     # noqa: E402
from report.cells import (CELL_VALUE_STYLE, FLAG_NEW_STYLE_PREFIX, FLAG_OLD_STYLE_PREFIX, GONE_ROW_STYLE,   # noqa: E402
                          LEGEND_STYLE_PREFIX, NEW_ROW_STYLE)
from report.docx_package import DOCUMENT_PART, STYLES_PART, THEME_PART, DocxPackage  # noqa: E402

# ---------------------------------------------------------------- constants

BODY_FONT = "Arial"
CODE_FONT = "Courier New"              # Google Docs renders it natively
# Headings: bold at every level, stepping down evenly to the 10 pt body (MC, 2026-12-04). Until then
# the levels kept pandoc's sizes, 20, 16, and 14 pt and then the body size in italic or plain, so a
# level 4 or 5 heading read as a line of body text. Per level: the size in points, and the space
# before and after in twentieths of a point.
HEADING_STYLES = {
    1: {"points": 16, "before": 360, "after": 120},
    2: {"points": 14, "before": 280, "after": 100},
    3: {"points": 12, "before": 240, "after": 80},
    4: {"points": 11, "before": 200, "after": 60},
    5: {"points": 10, "before": 160, "after": 60},
}
FIRST_REVISION_ID = 90001              # distinct from the ids pandoc gives bookmarks and comments
PREVIOUS_VALUE_STYLE = CELL_VALUE_STYLE + "Previous"   # the previous value of a flagged number, shown deleted
GONE_VALUE_STYLE = CELL_VALUE_STYLE + "Gone"           # a value of a table row the new render no longer has, shown deleted
GENERATED_VALUE_STYLES = (CELL_VALUE_STYLE, PREVIOUS_VALUE_STYLE, GONE_VALUE_STYLE)
BLUE = "0000FF"
# Text a source marks [text]{custom-style="Highlight"} is highlighted in yellow for the reviewer's
# decision: a passage kept from the issued text that the reviewer asked to see before it is dropped
# (MC, 2026-12-07). It is not a revision and survives acceptance, so the reviewer removes it by hand.
HIGHLIGHT_STYLE = "Highlight"

PAGE_SIZE = {
    "portrait": '<w:pgSz w:w="12240" w:h="15840"/>',
    "landscape": '<w:pgSz w:w="15840" w:h="12240" w:orient="landscape"/>',
}
PAGE_MARGINS = ('<w:pgMar w:top="1440" w:right="1440" w:bottom="1440" '
                'w:left="1440" w:header="720" w:footer="720" w:gutter="0"/>')

# Figures: every picture is as wide as the text of its section, and no taller than the text height
# less the room a caption needs, so a caption and its picture fit on one page (MC, 2026-12-08).
EMU_PER_TWIP = 635                     # Word measures pictures in English Metric Units and pages in twips
CAPTION_ROOM_TWIPS = 1440              # one inch left above a picture of full height for its caption
# A caption as verify_docx.py reads it: "Table" or "Figure", a label, and a full stop.
_CAPTION_TEXT = re.compile(r"^\s*(Table|Figure) [0-9]+(?:\.[0-9]+)?[a-z]?(?:-\w+)?(?: \((?:i|ii|iii|iv|v|vi)\))?\.")
_PARAGRAPH = re.compile(r"<w:p\b[^>]*>.*?</w:p>", re.S)
_WHITESPACE = re.compile(r"\s*")
_INLINE_PICTURE = re.compile(r"<wp:inline\b.*?</wp:inline>", re.S)
_SECTION = re.compile(r"<w:sectPr\b.*?</w:sectPr>", re.S)
_PICTURE_SIZE = re.compile(r'(<(?:wp:extent|a:ext)\b[^>]*?\bcx=")(\d+)("[^>]*?\bcy=")(\d+)(")')

_RUN = re.compile(r"<w:r\b[^>]*>.*?</w:r>", re.S)
_RUN_STYLE = re.compile(r'<w:rStyle w:val="(\w+)"\s*/>')
_DRAFT_MARK = re.compile(r"^(%s)?(Changed|Deleted)(\w*)$" % CELL_VALUE_STYLE)
_FLAG = re.compile(r"^Flag(Old|New)(\w+)$")
# The bold pandoc writes at the start of a run's properties, straight after the style. The schema
# puts w:b and w:bCs before w:color, so a colour added to a bold run goes after them.
_LEADING_BOLD = re.compile(r"^(?:\s*<w:b(?:Cs)?\b[^>]*/>)+")
_STYLE_SUFFIX_TO_STATUS = {}
for _status, _mark in change_classes.CHANGE_MARKS.items():
    _STYLE_SUFFIX_TO_STATUS.setdefault(_mark["style_suffix"], _status)


class PostprocessError(Exception):
    """The post-processor could not do what the profile requires."""


# ---------------------------------------------------------------- fonts, sizes, colours (every profile)


def restyle_theme(theme_xml, counts):
    theme_xml, counts["theme_fonts"] = re.subn(r'(<a:latin typeface=")[^"]*(")', r"\g<1>%s\g<2>" % BODY_FONT, theme_xml)
    return theme_xml


def restyle_styles(styles_xml, counts):
    """Fonts to Arial (code styles to Courier New), body text to 10 pt, every explicit style colour to black."""
    font_attribute = re.compile(r'(w:(?:ascii|hAnsi|cs|eastAsia)=")[^"]*(")')
    changed = {"style_fonts": 0}

    def restyle_fonts(style_match):
        block = style_match.group(0)
        is_code = re.search(r'w:styleId="[^"]*(?:Verbatim|SourceCode|Code)[^"]*"', block)
        block, made = font_attribute.subn(r"\g<1>%s\g<2>" % (CODE_FONT if is_code else BODY_FONT), block)
        changed["style_fonts"] += made
        return block

    styles_xml = re.sub(r"<w:style .*?</w:style>", restyle_fonts, styles_xml, flags=re.S)

    def default_fonts(defaults_match):
        block, made = font_attribute.subn(r"\g<1>%s\g<2>" % BODY_FONT, defaults_match.group(0))
        changed["style_fonts"] += made
        return block

    styles_xml = re.sub(r"<w:docDefaults>.*?</w:docDefaults>", default_fonts, styles_xml, flags=re.S)
    counts["style_fonts"] = changed["style_fonts"]

    # Body text at 10 pt: pandoc's body styles carry size 22 (11 pt, in half-points) and the
    # document defaults carry 24; headings keep their own larger sizes.
    size_changes = styles_xml.count('w:sz w:val="22"') + styles_xml.count('w:szCs w:val="22"')
    styles_xml = styles_xml.replace('w:sz w:val="22"', 'w:sz w:val="20"').replace('w:szCs w:val="22"', 'w:szCs w:val="20"')

    def default_sizes(defaults_match):
        block = defaults_match.group(1)
        changed["default_sizes"] = block.count('w:sz w:val="24"') + block.count('w:szCs w:val="24"')
        return block.replace('w:sz w:val="24"', 'w:sz w:val="20"').replace('w:szCs w:val="24"', 'w:szCs w:val="20"')

    styles_xml = re.sub(r"(<w:docDefaults>.*?</w:docDefaults>)", default_sizes, styles_xml, flags=re.S)
    counts["body_text_size"] = size_changes + changed.get("default_sizes", 0)

    # Black headings: the whole colour element is replaced, because Word writes a themeColor
    # attribute beside w:val.
    styles_xml, counts["style_colours"] = re.subn(r'<w:color\b(?![^>]*w:val="auto")[^>]*/>', '<w:color w:val="000000" />', styles_xml)
    return restyle_headings(styles_xml, counts)


def heading_style_pattern():
    """One heading paragraph style of HEADING_STYLES, whatever the order of the attributes of its
    opening tag: pandoc writes the style id first and Word writes the type first."""
    return re.compile(r'<w:style\b(?=[^>]*w:type="paragraph")[^>]*w:styleId="Heading([1-%d])"[^>]*>.*?</w:style>' % max(HEADING_STYLES), re.S)


def restyle_headings(styles_xml, counts):
    """The heading paragraph styles of HEADING_STYLES: bold, upright, at the level's size and spacing.
    Run after the body sizes are set, so a heading size is not read as a body size."""
    counts["heading_styles"] = 0

    def restyle(style_match):
        block = style_match.group(0)
        level = HEADING_STYLES[int(style_match.group(1))]
        half_points = level["points"] * 2
        spacing = '<w:spacing w:before="%d" w:after="%d"/>' % (level["before"], level["after"])
        block, replaced = re.subn(r"<w:spacing\b[^>]*/>", spacing, block, count=1)
        if not replaced and "</w:pPr>" in block:
            block = block.replace("</w:pPr>", spacing + "</w:pPr>", 1)
        block = re.sub(r"<w:(?:b|bCs|i|iCs|sz|szCs)\b[^>]*/>\s*", "", block)
        if "<w:rPr>" not in block:
            block = block.replace("</w:style>", "<w:rPr></w:rPr></w:style>")
        bold, size = "<w:b/><w:bCs/>", '<w:sz w:val="%d"/><w:szCs w:val="%d"/>' % (half_points, half_points)
        fonts = re.search(r"<w:rPr>\s*<w:rFonts\b[^>]*/>", block)      # bold follows the fonts, the size closes the run properties
        block = block.replace(fonts.group(0), fonts.group(0) + bold, 1) if fonts else block.replace("<w:rPr>", "<w:rPr>" + bold, 1)
        counts["heading_styles"] += 1
        return block.replace("</w:rPr>", size + "</w:rPr>", 1)

    return heading_style_pattern().sub(restyle, styles_xml)


def define_character_style(styles_xml, style_id, run_properties):
    """Define (or redefine) one character style with the given run properties."""
    definition = ('<w:style w:type="character" w:styleId="%s"><w:name w:val="%s" /><w:basedOn w:val="DefaultParagraphFont" />'
                  '%s</w:style>' % (style_id, style_id, run_properties))
    if re.search(r'w:styleId="%s"' % style_id, styles_xml):
        return re.sub(r'<w:style [^>]*w:styleId="%s".*?</w:style>' % style_id, lambda match: definition, styles_xml, count=1, flags=re.S)
    return styles_xml.replace("</w:styles>", definition + "</w:styles>")


def remove_character_style(styles_xml, style_id):
    return re.sub(r'<w:style [^>]*w:styleId="%s".*?</w:style>' % style_id, "", styles_xml, flags=re.S)


# ---------------------------------------------------------------- table layouts


def _cell_text(cell_xml):
    return re.sub(r"\s+", " ", "".join(re.findall(r"<w:t(?:\s[^>]*)?>([^<]*)</w:t>", cell_xml))).strip()


def _centre(cell_xml):
    """Centre every paragraph of a cell. w:jc goes at the end of w:pPr: placed before w:pStyle
    it is out of schema order and Word ignores it."""
    if "<w:pPr>" in cell_xml:
        return cell_xml.replace("</w:pPr>", '<w:jc w:val="center"/></w:pPr>')
    return cell_xml.replace("<w:p>", '<w:p><w:pPr><w:jc w:val="center"/></w:pPr>')


def merge_header_spans(table_xml):
    """Merge a two-level header written the STYLE.md section 3.2 way; returns (xml, was two-level).

    The source writes a pipe table whose header row has an empty first cell and the outer
    labels repeated once per column, and whose first body row carries the inner labels.
    Adjacent identical header cells are merged and centred, the first body row becomes a
    second header row, and the row label spans both header rows. A table not written that
    way, or with fewer than two rows, is returned untouched.
    """
    rows = re.findall(r"<w:tr\b.*?</w:tr>", table_xml, flags=re.S)
    if len(rows) < 2:
        return table_xml, False
    head = rows[0]
    cells = re.findall(r"<w:tc>.*?</w:tc>", head, flags=re.S)
    texts = [_cell_text(cell) for cell in cells]
    if not cells or texts[0] != "" or len(set(text for text in texts if text)) == len([text for text in texts if text]):
        return table_xml, False
    merged, index = [], 0
    while index < len(cells):
        last = index
        while last + 1 < len(cells) and texts[last + 1] == texts[index] and texts[index] != "":
            last += 1
        span = last - index + 1
        cell = cells[index]
        if span > 1:
            properties = '<w:gridSpan w:val="%d"/>' % span
            if "<w:tcPr>" in cell:
                cell = cell.replace("<w:tcPr>", "<w:tcPr>" + properties, 1)
            else:
                cell = cell.replace("<w:tc>", "<w:tc><w:tcPr>" + properties + "</w:tcPr>", 1)
            cell = _centre(cell)
        merged.append(cell)
        index = last + 1
    # The first body row becomes a second header row: repeated on each page, bold, centred.
    second = rows[1]
    if "<w:trPr>" in second:
        second = second.replace("<w:trPr>", "<w:trPr><w:tblHeader/>", 1)
    else:
        second = re.sub(r"(<w:tr\b[^>]*>)", r"\1<w:trPr><w:tblHeader/></w:trPr>", second, count=1)
    second = re.sub(r"<w:r>(<w:rPr>)?", lambda match: "<w:r><w:rPr><w:b/>" + ("" if match.group(1) else "</w:rPr>"), second)
    second = second.replace("<w:rPr><w:b/></w:rPr><w:rPr>", "<w:rPr><w:b/>")
    second_cells = re.findall(r"<w:tc>.*?</w:tc>", second, flags=re.S)
    # The row label spans both header rows: it moves up into the empty top-left cell.
    label_cell = second_cells[0]
    span_properties = '<w:vMerge w:val="restart"/><w:vAlign w:val="center"/>'
    if "<w:tcPr>" not in label_cell:
        top_left = label_cell.replace("<w:tc>", "<w:tc><w:tcPr>" + span_properties + "</w:tcPr>", 1)
    else:
        top_left = label_cell.replace("<w:tcPr>", "<w:tcPr>" + span_properties, 1)
    continuation = '<w:tc><w:tcPr><w:vMerge/></w:tcPr><w:p><w:pPr><w:pStyle w:val="Compact"/></w:pPr></w:p></w:tc>'
    merged[0] = top_left
    centred = [continuation if position == 0 else _centre(cell) for position, cell in enumerate(second_cells)]
    second = second[:second.index("<w:tc>")] + "".join(centred) + "</w:tr>"
    new_head = head[:head.index("<w:tc>")] + "".join(merged) + "</w:tr>"
    return table_xml.replace(head, new_head, 1).replace(rows[1], second, 1), True


def layout_two_level(table_xml):
    """Fixed layout for a two-level table: the label column at 28% of the width, the rest equal,
    a merged cell spanning the sum of its columns, and every value centred under its header."""
    column_count = table_xml.count("<w:gridCol")
    if column_count < 2:
        return table_xml
    first = int(5000 * profiles.TWO_LEVEL_FIRST_COLUMN_SHARE)
    other = (5000 - first) // (column_count - 1)
    shares = [first] + [other] * (column_count - 1)
    grid = "<w:tblGrid>" + "".join('<w:gridCol w:w="%d" />' % int(profiles.TWO_LEVEL_TEXT_WIDTH_TWIPS * share / 5000)
                                   for share in shares) + "</w:tblGrid>"
    table_xml = re.sub(r"<w:tblGrid>.*?</w:tblGrid>", grid, table_xml, flags=re.S)
    table_xml = re.sub(r"<w:tblW [^>]*/>", '<w:tblW w:w="5000" w:type="pct" />', table_xml)
    table_xml = re.sub(r'<w:tblLayout w:type="[^"]*" ?/>', '<w:tblLayout w:type="fixed" />', table_xml)
    if "<w:tblLayout" not in table_xml:
        table_xml = table_xml.replace("<w:tblLook", '<w:tblLayout w:type="fixed" /><w:tblLook', 1)
    rows = re.findall(r"<w:tr\b.*?</w:tr>", table_xml, flags=re.S)
    new_rows = []
    for row_index, row in enumerate(rows):
        column, out = 0, []
        for cell in re.findall(r"<w:tc>.*?</w:tc>", row, flags=re.S):
            span = int((re.search(r'<w:gridSpan w:val="(\d+)"', cell) or [None, "1"])[1])
            width = '<w:tcW w:w="%d" w:type="pct" />' % sum(shares[column:column + span])
            cell = re.sub(r"<w:tcW [^>]*/>", "", cell)
            if "<w:tcPr>" in cell:
                cell = cell.replace("<w:tcPr>", "<w:tcPr>" + width, 1)
            else:
                cell = cell.replace("<w:tc>", "<w:tc><w:tcPr>" + width + "</w:tcPr>", 1)
            if row_index >= 2 and column >= 1 and "<w:jc " not in cell:
                cell = _centre(cell)
            out.append(cell)
            column += span
        new_rows.append(row[:row.index("<w:tc>")] + "".join(out) + "</w:tr>")
    for old, new in zip(rows, new_rows):
        table_xml = table_xml.replace(old, new, 1)
    return table_xml


def _cell_margins(twips):
    return ('<w:tblCellMar><w:left w:w="%d" w:type="dxa" /><w:right w:w="%d" w:type="dxa" /></w:tblCellMar>' % (twips, twips))


def layout_autofit_full_width(table_xml, cell_margin_twips, two_level_headers):
    """The `plan` layout: autofit at 100% of the section width with small cell margins; a
    two-level table gets the fixed layout of layout_two_level instead."""
    two_level = False
    if two_level_headers:
        table_xml, two_level = merge_header_spans(table_xml)
    margins = _cell_margins(cell_margin_twips)
    if two_level:
        table_xml = layout_two_level(table_xml)
        table_xml = re.sub(r"<w:tblCellMar>.*?</w:tblCellMar>", "", table_xml, flags=re.S)
        return table_xml.replace("<w:tblLook", margins + "<w:tblLook", 1)
    column_count = table_xml.count("<w:gridCol")
    if column_count:
        grid = "<w:tblGrid>" + "".join('<w:gridCol w:w="%d" />' % int(9360 / column_count) for _ in range(column_count)) + "</w:tblGrid>"
        table_xml = re.sub(r"<w:tblGrid>.*?</w:tblGrid>", grid, table_xml, flags=re.S)
    table_xml = re.sub(r"<w:tblW [^>]*/>", '<w:tblW w:w="5000" w:type="pct" />', table_xml)
    table_xml = re.sub(r"<w:tblCellMar>.*?</w:tblCellMar>", "", table_xml, flags=re.S)
    table_xml = table_xml.replace('<w:tblLayout w:type="fixed" />', '<w:tblLayout w:type="autofit" />' + margins)
    if "<w:tblCellMar>" not in table_xml:
        table_xml = table_xml.replace("<w:tblLook", margins + "<w:tblLook", 1)
    return re.sub(r'<w:tcW w:type="[^"]*" w:w="\d+" */>', '<w:tcW w:w="0" w:type="auto" />', table_xml)


def layout_weighted(table_xml, total_twips, weights):
    """Full-width autofit with proportional column widths and zero left and right cell padding."""
    scale = total_twips / sum(weights)
    widths = [int(weight * scale) for weight in weights]
    grid = "<w:tblGrid>" + "".join('<w:gridCol w:w="%d" />' % width for width in widths) + "</w:tblGrid>"
    table_xml = re.sub(r"<w:tblGrid>.*?</w:tblGrid>", grid, table_xml, flags=re.S)
    margins = _cell_margins(0)
    table_xml = table_xml.replace('<w:tblLayout w:type="fixed" />', '<w:tblLayout w:type="autofit" />' + margins)
    if "<w:tblCellMar>" not in table_xml:
        table_xml = table_xml.replace("<w:tblLook", margins + "<w:tblLook", 1)
    cycle = itertools.cycle(widths)
    return re.sub(r'<w:tcW w:type="[^"]*" w:w="\d+" */>', lambda match: '<w:tcW w:type="dxa" w:w="%d" />' % next(cycle), table_xml)


def layout_by_first_header_cell(table_xml, rules):
    """The `report` layout: weights chosen by the text of the table's first header cell."""
    first = re.search(r"<w:t[^>]*>([^<]*)</w:t>", table_xml)
    head = first.group(1) if first else ""
    column_count = table_xml.count("<w:gridCol")
    for rule in rules:
        if rule["first_header_cell"] == head:
            weights = list(rule["weights"][:column_count])
            weights += [rule["further_column_weight"]] * (column_count - len(weights))
            total = profiles.LANDSCAPE_TEXT_TWIPS if rule["page"] == "landscape" else profiles.PORTRAIT_TEXT_TWIPS
            return layout_weighted(table_xml, total, weights)
    return layout_weighted(table_xml, profiles.PORTRAIT_TEXT_TWIPS, [1] * column_count)


def lay_out_tables(document_xml, profile, table_layout_rules, counts):
    layout = profile["table_layout"]

    def lay_out(match):
        table_xml = match.group(0)
        if layout == profiles.TABLE_LAYOUT_AUTOFIT:
            new = layout_autofit_full_width(table_xml, profile["cell_margin_twips"], profile["two_level_headers"])
        elif layout == profiles.TABLE_LAYOUT_FIRST_COLUMN_WIDE:
            column_count = table_xml.count("<w:gridCol")
            weights = [profiles.FIRST_COLUMN_WEIGHT] + [profiles.OTHER_COLUMN_WEIGHT] * (column_count - 1)
            new = layout_weighted(table_xml, profiles.LANDSCAPE_TEXT_TWIPS, weights)
        else:
            new = layout_by_first_header_cell(table_xml, table_layout_rules)
        counts["tables_laid_out"] += int(new != table_xml)
        return new

    counts["tables"] = len(re.findall(r"<w:tbl>", document_xml))
    counts["tables_laid_out"] = 0
    return re.sub(r"<w:tbl>.*?</w:tbl>", lay_out, document_xml, flags=re.S)


# ---------------------------------------------------------------- table text size

# The run properties that follow the size in the schema's order (CT_RPr), so the size is written before them.
_AFTER_RUN_SIZE = re.compile(r"<w:(?:highlight|u|effect|bdr|shd|fitText|vertAlign|rtl|cs|em|lang|eastAsianLayout|specVanish|oMath|rPrChange)[ />]")
_TABLE_RUN = re.compile(r"(<w:r(?: [^>]*)?>)(<w:rPr>(.*?)</w:rPr>)?", re.S)


def size_table_text(document_xml, points, counts):
    """Give every run inside a table the text size `points` (profiles.TABLE_TEXT_POINTS). A run that
    already states a size keeps it. The size is written on the run, so the paragraph styles of the
    cells stay as pandoc wrote them and a tool that reads them sees no change."""
    size = '<w:sz w:val="%d" /><w:szCs w:val="%d" />' % (points * 2, points * 2)
    counts["table_runs_sized"] = 0

    def size_run(match):
        opening, properties, inner = match.group(1), match.group(2), match.group(3)
        if properties is None:
            counts["table_runs_sized"] += 1
            return "%s<w:rPr>%s</w:rPr>" % (opening, size)
        if "<w:sz " in inner or "<w:sz/" in inner:
            return match.group(0)
        later = _AFTER_RUN_SIZE.search(inner)
        position = later.start() if later else len(inner)
        counts["table_runs_sized"] += 1
        return "%s<w:rPr>%s%s%s</w:rPr>" % (opening, inner[:position], size, inner[position:])

    return re.sub(r"<w:tbl>.*?</w:tbl>", lambda table: _TABLE_RUN.sub(size_run, table.group(0)), document_xml, flags=re.S)


# ---------------------------------------------------------------- marks into revisions


def _revision(kind, identifier, author, date, inner):
    return '<w:%s w:id="%d" w:author="%s" w:date="%s">%s</w:%s>' % (kind, identifier, html.escape(author, quote=True), date, inner, kind)


def _as_deleted(run_xml):
    return re.sub(r"<w:t(\s[^>]*)?>", r"<w:delText\1>", run_xml).replace("</w:t>", "</w:delText>")


def _mark_row(row_xml, kind, identifier, author, date):
    """Mark a whole table row as a tracked insertion or deletion (accepting or rejecting it removes the row)."""
    marker = '<w:%s w:id="%d" w:author="%s" w:date="%s"/>' % (kind, identifier, html.escape(author, quote=True), date)
    if "<w:trPr>" in row_xml:
        return row_xml.replace("</w:trPr>", marker + "</w:trPr>", 1)
    if "<w:trPr />" in row_xml or "<w:trPr/>" in row_xml:
        return re.sub(r"<w:trPr ?/>", "<w:trPr>" + marker + "</w:trPr>", row_xml, count=1)
    return re.sub(r"(<w:tr\b[^>]*>)", lambda match: match.group(1) + "<w:trPr>" + marker + "</w:trPr>", row_xml, count=1)


def marks_into_revisions(document_xml, marks, author, revision_date, vintage, counts, authors_written):
    """Turn styled runs into Word revisions.

    Draft marks (Changed<N>, Deleted<N>, and a generated value inside one) become revisions
    by "<author>, draft <N>" when `marks` is tracked. A data-refresh flag always takes the
    text colour of its class and the CellValue style. A class that needs attention
    (change_classes.STATUSES_THAT_NEED_ATTENTION) is also a revision by "Data refresh
    <vintage>: <class>": the previous value a deletion, the new value an insertion. A table
    row the new render no longer has is a tracked row deletion.
    """
    identifiers = itertools.count(FIRST_REVISION_ID)
    counts["draft_mark_revisions"] = 0
    counts["data_refresh_revisions"] = 0
    counts["data_refresh_colour_marks"] = 0
    counts["table_rows_marked"] = 0

    def coloured_run(before, style_element, status, after):
        """One run rebuilt with a style and the text colour of a class, its run properties in the
        order of the schema: the style, then the bold of a significant value, then the colour."""
        colour = '<w:color w:val="%s" />' % change_classes.CHANGE_MARKS[status]["text_colour"]
        bold = _LEADING_BOLD.match(after)
        bold_elements = bold.group(0) if bold else ""
        return before + style_element + bold_elements + colour + after[len(bold_elements):]

    def need(value, what, style):
        if not value:
            raise PostprocessError("the document holds %s runs; pass %s" % (style, what))
        return value

    def refresh_author(status):
        label = change_classes.revision_author(need(vintage, "--vintage", "data-refresh"), status)
        authors_written.add(label)
        return label

    def mark_rows(row_match):
        row_xml = row_match.group(0)
        if 'w:val="%s"' % GONE_ROW_STYLE in row_xml:
            counts["table_rows_marked"] += 1
            return _mark_row(row_xml, "del", next(identifiers), refresh_author(change_classes.GONE), revision_date)
        return row_xml

    document_xml = re.sub(r"<w:tr\b.*?</w:tr>", mark_rows, document_xml, flags=re.S)

    def convert(run_match):
        run_xml = run_match.group(0)
        style = _RUN_STYLE.search(run_xml)
        if style is None:
            return run_xml
        name = style.group(1)
        before, after = run_xml[:style.start()], run_xml[style.end():]
        draft = _DRAFT_MARK.match(name)
        if draft is not None:
            if marks != profiles.MARKS_TRACKED:
                return run_xml
            is_value, kind, draft_number = draft.group(1), draft.group(2), draft.group(3)
            label = need(author, "--author", name) + (", draft %s" % draft_number if draft_number else "")
            authors_written.add(label)
            counts["draft_mark_revisions"] += 1
            run_xml = before + ('<w:rStyle w:val="%s" />' % CELL_VALUE_STYLE if is_value else "") + after
            if kind == "Changed":
                return _revision("ins", next(identifiers), label, revision_date, run_xml)
            return _revision("del", next(identifiers), label, revision_date, _as_deleted(run_xml))
        flag = _FLAG.match(name)
        if flag is None:
            return run_xml
        if name == NEW_ROW_STYLE:   # the label of a table row the previous render did not have: coloured, not tracked
            counts["data_refresh_colour_marks"] += 1
            return coloured_run(before, "", change_classes.NEW, after)
        if name == GONE_ROW_STYLE:
            counts["data_refresh_revisions"] += 1
            return _revision("del", next(identifiers), refresh_author(change_classes.GONE), revision_date, _as_deleted(before + after))
        status = _STYLE_SUFFIX_TO_STATUS.get(flag.group(2))
        if status is None:
            raise PostprocessError("unknown flag style %r" % name)
        if flag.group(1) == "Old":
            counts["data_refresh_revisions"] += 1
            style_name = GONE_VALUE_STYLE if status == change_classes.GONE else PREVIOUS_VALUE_STYLE
            run_xml = before + '<w:rStyle w:val="%s" />' % style_name + after
            return _revision("del", next(identifiers), refresh_author(status), revision_date, _as_deleted(run_xml))
        run_xml = coloured_run(before, '<w:rStyle w:val="%s" />' % CELL_VALUE_STYLE, status, after)
        if change_classes.is_tracked(status):
            counts["data_refresh_revisions"] += 1
            return _revision("ins", next(identifiers), refresh_author(status), revision_date, run_xml)
        counts["data_refresh_colour_marks"] += 1
        return run_xml

    return _RUN.sub(convert, document_xml)


def leftover_mark_styles(document_xml):
    """The mark styles still on a run after conversion (there must be none in tracked mode)."""
    return sorted({name for name in _RUN_STYLE.findall(document_xml) if _DRAFT_MARK.match(name) or _FLAG.match(name)})


# ---------------------------------------------------------------- the final section


def set_final_section(document_xml, profile, final_section, counts):
    """Give the body-final section an explicit page size (the last w:sectPr governs the document's end)."""
    start = document_xml.rfind("<w:sectPr")
    if start == -1:
        raise PostprocessError("no body-final sectPr found")
    end = document_xml.index("</w:sectPr>", start)
    section = document_xml[start:end]
    original = section
    if profile["final_section"] == profiles.FINAL_SECTION_FROM_OPTION:
        if "<w:pgSz" not in section:
            open_end = section.index(">") + 1
            section = section[:open_end] + PAGE_SIZE[final_section] + PAGE_MARGINS + section[open_end:]
    else:
        landscape = PAGE_SIZE["landscape"]
        if "<w:pgSz" in section:
            section = re.sub(r"<w:pgSz[^>]*/>", landscape, section)
        elif "<w:pgMar" in section:
            section = section.replace("<w:pgMar", landscape + "<w:pgMar", 1)
        else:
            open_end = section.index(">") + 1
            section = section[:open_end] + landscape + section[open_end:]
    counts["final_section"] = int(section != original)
    return document_xml[:start] + section + document_xml[end:]


# ---------------------------------------------------------------- figures and captions (every profile)

def _text_area_twips(section_xml):
    """(text width, text height) of one section in twips: its page size less its margins. A section
    that states no page size is letter portrait with the house margins."""
    size = re.search(r"<w:pgSz\b[^>]*>", section_xml or "")
    margins = re.search(r"<w:pgMar\b[^>]*>", section_xml or "")

    def twips(element, attribute, default):
        found = re.search(r'\bw:%s="(\d+)"' % attribute, element.group(0)) if element else None
        return int(found.group(1)) if found else default

    width = twips(size, "w", profiles.LETTER_WIDTH_TWIPS) - twips(margins, "left", profiles.PAGE_MARGIN_TWIPS) \
        - twips(margins, "right", profiles.PAGE_MARGIN_TWIPS)
    height = twips(size, "h", profiles.LETTER_HEIGHT_TWIPS) - twips(margins, "top", profiles.PAGE_MARGIN_TWIPS) \
        - twips(margins, "bottom", profiles.PAGE_MARGIN_TWIPS)
    return width, height


def size_pictures_to_the_text_width(document_xml, counts):
    """Every inline picture fills the text width of its section, its proportions kept.

    Reads each inline picture and the section properties that follow it (a section's properties
    close the section). The picture is scaled to the section's text width; one that would then be
    taller than the text height less CAPTION_ROOM_TWIPS is scaled to that height instead, so the
    caption above it fits on the same page. Writes the new size on the picture's two size elements."""
    sections = [(match.start(), match.group(0)) for match in _SECTION.finditer(document_xml)]
    counts["pictures"] = counts["pictures_sized"] = 0

    def resize(picture_match):
        counts["pictures"] += 1
        picture = picture_match.group(0)
        governing = next((xml for start, xml in sections if start > picture_match.start()), None)
        text_width, text_height = _text_area_twips(governing)
        extent = re.search(r'<wp:extent\b[^>]*?\bcx="(\d+)"[^>]*?\bcy="(\d+)"', picture)
        if not extent or not int(extent.group(1)) or not int(extent.group(2)):
            raise PostprocessError("picture %d states no size" % counts["pictures"])
        old_width, old_height = int(extent.group(1)), int(extent.group(2))
        scale = min(text_width * EMU_PER_TWIP / old_width, (text_height - CAPTION_ROOM_TWIPS) * EMU_PER_TWIP / old_height)
        new_width, new_height = int(round(old_width * scale)), int(round(old_height * scale))
        if (new_width, new_height) == (old_width, old_height):
            return picture

        def write_size(size_match):
            if (int(size_match.group(2)), int(size_match.group(4))) != (old_width, old_height):
                return size_match.group(0)   # some other size inside the picture: left as it is
            return "%s%d%s%d%s" % (size_match.group(1), new_width, size_match.group(3), new_height, size_match.group(5))

        counts["pictures_sized"] += 1
        return _PICTURE_SIZE.sub(write_size, picture)

    return _INLINE_PICTURE.sub(resize, document_xml)


def keep_captions_with_what_they_name(document_xml, counts):
    """A caption is never parted from its table or picture by a page break.

    The house places a table's caption straight above the table and a figure's caption straight
    below the picture (STYLE.md section 3.2). Reads every paragraph and what follows it: a table
    caption with a table next, and a picture paragraph with a figure caption next, get Word's
    keep-with-next. Nothing else is kept, so two figures in a row are not chained to one page."""
    counts["captions_kept_with_what_they_name"] = 0

    def caption_kind(paragraph):
        found = _CAPTION_TEXT.match(html.unescape("".join(re.findall(r"<w:t\b[^>]*>([^<]*)</w:t>", paragraph))))
        return found.group(1) if found else None

    def keep(paragraph_match):
        paragraph = paragraph_match.group(0)
        if "<w:keepNext" in paragraph:
            return paragraph
        next_start = _WHITESPACE.match(document_xml, paragraph_match.end()).end()
        if "<w:drawing" in paragraph:
            next_paragraph = _PARAGRAPH.match(document_xml, next_start)
            wanted = bool(next_paragraph) and "<w:drawing" not in next_paragraph.group(0) \
                and caption_kind(next_paragraph.group(0)) == "Figure"
        else:
            wanted = caption_kind(paragraph) == "Table" and document_xml.startswith(("<w:tbl>", "<w:tbl "), next_start)
        if not wanted:
            return paragraph
        counts["captions_kept_with_what_they_name"] += 1
        keep_next = "<w:keepNext />"
        style = re.search(r"<w:pPr>\s*<w:pStyle\b[^>]*/>", paragraph)   # the schema puts keepNext straight after the style
        if style:
            return paragraph[:style.end()] + keep_next + paragraph[style.end():]
        if "<w:pPr>" in paragraph:
            return paragraph.replace("<w:pPr>", "<w:pPr>" + keep_next, 1)
        open_end = paragraph.index(">") + 1
        return paragraph[:open_end] + "<w:pPr>" + keep_next + "</w:pPr>" + paragraph[open_end:]

    return _PARAGRAPH.sub(keep, document_xml)


# ---------------------------------------------------------------- the post-processor


def utc_now():
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def postprocess(input_path, output_path, profile_name, final_section=None, marks=None, revision_date=None, author=None,
                vintage=None, table_layout_rules=None, issue=False, steps_that_must_change=profiles.STEPS_THAT_MUST_CHANGE,
                size_the_table_text=True):
    """Post-process one Word file into a new file. Returns (counts by step, revision author labels written).
    `size_the_table_text=False` leaves table text at the body size whatever the profile says (the
    parity test with the Drive scripts, which do not size it)."""
    if profile_name not in profiles.PROFILES:
        raise PostprocessError("unknown profile %r; the profiles are %s" % (profile_name, ", ".join(sorted(profiles.PROFILES))))
    profile = profiles.PROFILES[profile_name]
    marks = marks or profile["default_marks"]
    final_section = final_section or ("landscape" if profile["final_section"] == profiles.FINAL_SECTION_FORCED_LANDSCAPE else "portrait")
    revision_date = revision_date or utc_now()
    if profile["table_layout"] == profiles.TABLE_LAYOUT_BY_FIRST_HEADER and table_layout_rules is None:
        table_layout_rules = []
    package = DocxPackage(input_path)
    counts, authors_written = {}, set()

    # ---- document.xml: tables, marks, the final section, pictures, captions
    document_xml = package.text(DOCUMENT_PART)
    document_xml = lay_out_tables(document_xml, profile, table_layout_rules, counts)
    document_xml = marks_into_revisions(document_xml, marks, author, revision_date, vintage, counts, authors_written)
    leftovers = leftover_mark_styles(document_xml)
    if marks == profiles.MARKS_TRACKED and leftovers:
        raise PostprocessError("mark styles remain on runs after conversion: %s" % ", ".join(leftovers))
    document_xml = set_final_section(document_xml, profile, final_section, counts)
    document_xml = size_pictures_to_the_text_width(document_xml, counts)   # after the final section has its page size
    document_xml = keep_captions_with_what_they_name(document_xml, counts)
    styles_in_use = set(_RUN_STYLE.findall(document_xml))
    if HIGHLIGHT_STYLE in styles_in_use:   # written on each run as well, so Word shows it whatever the style
        runs = len(re.findall(r'<w:rStyle w:val="%s"\s*/>' % HIGHLIGHT_STYLE, document_xml))
        document_xml, counts["highlighted_runs"] = re.subn(
            r'(<w:rPr><w:rStyle w:val="%s"\s*/>)(</w:rPr>)' % HIGHLIGHT_STYLE, r'\1<w:highlight w:val="yellow" />\2', document_xml)
        if counts["highlighted_runs"] != runs:
            raise PostprocessError("%d run(s) carry the Highlight style but only %d hold nothing else to place it beside"
                                   % (runs, counts["highlighted_runs"]))
    if issue:
        document_xml, counts["issue_styles_removed"] = re.subn(
            r'<w:rStyle w:val="(?:%s)"\s*/>' % "|".join(GENERATED_VALUE_STYLES), "", document_xml)
        document_xml = document_xml.replace("<w:rPr></w:rPr>", "")
    # Last of the document steps: the steps above match run properties as pandoc wrote them.
    if size_the_table_text and profile.get("table_text_points"):
        document_xml = size_table_text(document_xml, profile["table_text_points"], counts)
    package.set_text(DOCUMENT_PART, document_xml)

    # ---- theme and styles
    if package.has(THEME_PART):
        package.set_text(THEME_PART, restyle_theme(package.text(THEME_PART), counts))
    else:
        counts["theme_fonts"] = 0
    styles_xml = restyle_styles(package.text(STYLES_PART), counts)
    if profile["defines_mark_styles"]:
        blue_marks = {"Changed": '<w:rPr><w:color w:val="%s" /></w:rPr>' % BLUE,
                      "Deleted": '<w:rPr><w:color w:val="%s" /><w:strike /></w:rPr>' % BLUE}
        names = set(blue_marks)
        if marks == profiles.MARKS_BLUE:   # numbered marks are coloured too
            names |= {name for name in styles_in_use if _DRAFT_MARK.match(name) and not name.startswith(CELL_VALUE_STYLE)}
        for name in sorted(names):
            styles_xml = define_character_style(styles_xml, name, blue_marks["Changed" if name.startswith("Changed") else "Deleted"])
    if HIGHLIGHT_STYLE in styles_in_use:
        styles_xml = define_character_style(styles_xml, HIGHLIGHT_STYLE, '<w:rPr><w:highlight w:val="yellow" /></w:rPr>')
    # The generated-value styles carry no formatting, so a value looks like the text around it.
    for name in GENERATED_VALUE_STYLES:
        if issue:
            styles_xml = remove_character_style(styles_xml, name)
        elif name in styles_in_use or 'w:styleId="%s"' % name in styles_xml:
            styles_xml = define_character_style(styles_xml, name, "")
    # The legend names each class in the text colour of that class.
    for mark in change_classes.CHANGE_MARKS.values():
        name = LEGEND_STYLE_PREFIX + mark["style_suffix"]
        if name in styles_in_use and mark["text_colour"]:
            styles_xml = define_character_style(styles_xml, name, '<w:rPr><w:color w:val="%s" /></w:rPr>' % mark["text_colour"])
    # Styles pandoc defined for names the conversion has consumed are dropped.
    for name in re.findall(r'w:styleId="((?:%s|%s)\w+|%s(?:Changed|Deleted)\w*)"' % (
            FLAG_OLD_STYLE_PREFIX, FLAG_NEW_STYLE_PREFIX, CELL_VALUE_STYLE), styles_xml):
        if name not in styles_in_use:
            styles_xml = remove_character_style(styles_xml, name)
    package.set_text(STYLES_PART, styles_xml)

    for step in steps_that_must_change:
        if not counts.get(step):
            raise PostprocessError("step %r changed nothing; the patterns no longer match this file (a Quarto change?)" % step)
    if counts["tables"] and not counts["tables_laid_out"]:
        raise PostprocessError("the document holds %d table(s) and the table layout changed none" % counts["tables"])
    package.write(output_path)
    return counts, sorted(authors_written)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("input")
    parser.add_argument("output")
    parser.add_argument("--profile", required=True, choices=sorted(profiles.PROFILES))
    parser.add_argument("--final-section", choices=("portrait", "landscape"))
    parser.add_argument("--marks", choices=(profiles.MARKS_TRACKED, profiles.MARKS_BLUE, profiles.MARKS_NONE))
    parser.add_argument("--revision-date", help="ISO 8601 UTC timestamp for the revisions; the run's time when omitted")
    parser.add_argument("--author", help="the author of draft revisions, written as '<author>, draft <N>'; there is no default")
    parser.add_argument("--vintage", help="the data vintage named in data-refresh revision authors")
    parser.add_argument("--table-layout-rules", help="JSON file of table-layout rules for the report profile")
    parser.add_argument("--issue", action="store_true", help="remove the CellValue style, for a copy sent outside Tidepool")
    arguments = parser.parse_args(argv)
    rules = None
    if arguments.table_layout_rules:
        with open(arguments.table_layout_rules, encoding="utf-8") as handle:
            rules = json.load(handle)
    try:
        counts, authors = postprocess(arguments.input, arguments.output, arguments.profile, arguments.final_section,
                                      arguments.marks, arguments.revision_date, arguments.author, arguments.vintage,
                                      rules, arguments.issue)
    except (PostprocessError, ValueError) as error:
        sys.exit("postprocess_docx: %s" % error)
    for step in sorted(counts):
        print("  %-24s %d" % (step, counts[step]))
    if authors:
        print("  revision authors: " + "; ".join(authors))
    print("post-processed %s -> %s (profile %s)" % (arguments.input, arguments.output, arguments.profile))


if __name__ == "__main__":
    main()
