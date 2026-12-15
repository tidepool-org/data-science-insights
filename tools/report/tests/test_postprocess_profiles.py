"""The post-processor's profiles on hand-built Word files (report tools plan, section 7.1)."""

import os
import re

from report_test_helpers import (STYLES_XML, build_docx, document_xml, folder_hashes, paragraph, raises, run, run_tests, table,
                                 temporary_folder)

from report import docx_package, profiles
from report.postprocess_docx import PostprocessError, postprocess

TABLE_ROWS = [["Filter", "Users", "Days"], ["All", "120", "3,400"], ["Final", "40", "1,200"]]
TWO_LEVEL_ROWS = [["", "Temporary basal", "Temporary basal", "Automated bolus", "Automated bolus"],
                  ["Outcome", "RAI", "URAI", "RAI", "URAI"], ["Time in range", "61.2", "62.0", "64.9", "65.1"]]


def _document(folder, *blocks, **options):
    return build_docx(os.path.join(folder, "render.docx"), document_xml(*blocks, **options))


def _parts(path):
    package = docx_package.DocxPackage(path)
    return package.text(docx_package.DOCUMENT_PART), package.text(docx_package.STYLES_PART), package.text(docx_package.THEME_PART)


def test_every_profile_sets_fonts_sizes_and_colours():
    for profile in sorted(profiles.PROFILES):
        with temporary_folder() as folder:
            output = os.path.join(folder, "out.docx")
            counts, _ = postprocess(_document(folder, paragraph("Text."), table(TABLE_ROWS)), output, profile)
            _, styles, theme = _parts(output)
            assert 'typeface="Calibri' not in theme and theme.count('typeface="Arial"') == 2, profile
            assert 'w:ascii="Cambria"' not in styles and 'w:ascii="Arial"' in styles, profile
            assert 'w:styleId="VerbatimChar"' in styles and 'w:ascii="Courier New"' in styles, profile
            assert 'w:sz w:val="22"' not in styles and 'w:sz w:val="24"' not in styles and 'w:sz w:val="32"' in styles, profile
            assert '<w:color w:val="000000" />' in styles and "themeColor" not in styles, profile
            assert all(counts[step] > 0 for step in profiles.STEPS_THAT_MUST_CHANGE), profile


def test_headings_are_bold_and_step_down_to_the_body_size():
    # Pandoc's heading styles as a render carries them: levels 1 to 3 sized and plain, level 4 italic
    # at the body size, level 5 plain at the body size, level 6 outside the restyled levels.
    def heading(level, run_properties):
        return ('<w:style w:type="paragraph" w:styleId="Heading%d"><w:name w:val="heading %d"/><w:pPr><w:keepNext/>'
                '<w:spacing w:before="80" w:after="40"/><w:outlineLvl w:val="%d"/></w:pPr><w:rPr><w:rFonts w:asciiTheme="majorHAnsi"/>%s'
                '<w:color w:val="0F4761" w:themeColor="accent1"/></w:rPr></w:style>' % (level, level, level - 1, run_properties))
    headings = "".join([heading(2, '<w:sz w:val="32"/><w:szCs w:val="32"/>'), heading(4, "<w:i/><w:iCs/>"), heading(5, ""),
                        heading(6, "<w:i/><w:iCs/>")])
    # pandoc writes the style id before the type and a space before each closing slash
    headings = headings.replace('<w:style w:type="paragraph" w:styleId="Heading5">', '<w:style w:styleId="Heading5" w:type="paragraph">') \
        .replace("<w:i/><w:iCs/><w:color", "<w:i />\n      <w:iCs />\n      <w:color", 1)
    styles = STYLES_XML.replace("</w:styles>", headings + "</w:styles>")
    with temporary_folder() as folder:
        source = build_docx(os.path.join(folder, "render.docx"), document_xml(paragraph("Text.")), styles=styles)
        output = os.path.join(folder, "out.docx")
        counts, _ = postprocess(source, output, "plan")
        _, restyled, _ = _parts(output)
        assert counts["heading_styles"] == 4, counts["heading_styles"]        # levels 1, 2, 4, and 5 of the fixture
        for level, points in ((1, 16), (2, 14), (4, 11), (5, 10)):
            block = re.search(r'<w:style [^>]*w:styleId="Heading%d".*?</w:style>' % level, restyled, flags=re.S).group(0)
            assert block.count("<w:b/>") == 1 and "<w:i/>" not in block and "<w:iCs/>" not in block, block
            assert block.count('<w:sz w:val="%d"/>' % (points * 2)) == 1 and block.count("<w:sz ") == 1, block
            assert block.index("<w:b/>") < block.index("<w:color") < block.index("<w:sz "), block     # the schema's order
        level_4 = re.search(r'<w:style [^>]*w:styleId="Heading4".*?</w:style>', restyled, flags=re.S).group(0)
        assert '<w:spacing w:before="200" w:after="60"/>' in level_4 and level_4.count("<w:spacing") == 1, level_4
        level_6 = re.search(r'<w:style [^>]*w:styleId="Heading6".*?</w:style>', restyled, flags=re.S).group(0)
        assert "<w:i/>" in level_6 and "<w:b/>" not in level_6, level_6


def test_the_plan_profile_lays_tables_out_at_full_width_with_small_margins():
    with temporary_folder() as folder:
        output = os.path.join(folder, "out.docx")
        postprocess(_document(folder, table(TABLE_ROWS)), output, "plan")
        document, _, _ = _parts(output)
        assert '<w:tblW w:w="5000" w:type="pct" />' in document and '<w:tblLayout w:type="autofit" />' in document
        assert '<w:left w:w="60" w:type="dxa" />' in document and document.count('<w:gridCol w:w="3120" />') == 3


def test_the_plan_profile_merges_a_two_level_header():
    with temporary_folder() as folder:
        output = os.path.join(folder, "out.docx")
        postprocess(_document(folder, table(TWO_LEVEL_ROWS)), output, "plan")
        document, _, _ = _parts(output)
        assert document.count('<w:gridSpan w:val="2"/>') == 2 and '<w:vMerge w:val="restart"/>' in document
        assert '<w:tblLayout w:type="fixed" />' in document and document.count("<w:tblHeader") == 2
        assert '<w:tcW w:w="1400" w:type="pct" />' in document, "the label column is 28% of the width"


def test_a_one_row_table_is_handled():
    # RFAI/postprocess_pln_docx.py raised on a table with fewer than two rows (plan section 2.2).
    with temporary_folder() as folder:
        postprocess(_document(folder, table([["Only", "row"]])), os.path.join(folder, "out.docx"), "plan")


def test_the_landscape_profiles_weight_columns_and_force_landscape():
    with temporary_folder() as folder:
        output = os.path.join(folder, "out.docx")
        postprocess(_document(folder, table(TABLE_ROWS)), output, "tables_landscape")
        document, _, _ = _parts(output)
        widths = [int(width) for width in re.findall(r'<w:gridCol w:w="(\d+)" />', document)]
        assert widths == [int(30 * 12960 / 48), int(9 * 12960 / 48), int(9 * 12960 / 48)], widths
        assert '<w:left w:w="0" w:type="dxa" />' in document
        assert docx_package.final_section_orientation(document) == "landscape"
    with temporary_folder() as folder:
        output = os.path.join(folder, "out.docx")
        postprocess(_document(folder, table(TABLE_ROWS)), output, "report", table_layout_rules=profiles.IR6B_TABLE_LAYOUT_RULES)
        document, _, _ = _parts(output)
        widths = [int(width) for width in re.findall(r'<w:gridCol w:w="(\d+)" />', document)]
        assert widths == [int(36 * 9360 / 68), int(16 * 9360 / 68), int(16 * 9360 / 68)], "the 'Filter' rule: 36, then 16 each"


def test_the_final_section_gets_an_explicit_page_size():
    with temporary_folder() as folder:
        output = os.path.join(folder, "out.docx")
        postprocess(_document(folder, paragraph("Text.")), output, "plan", final_section="landscape")
        document, _, _ = _parts(output)
        assert 'w:orient="landscape"' in document and "<w:pgMar" in document
        portrait = os.path.join(folder, "portrait.docx")
        postprocess(_document(folder, paragraph("Text.")), portrait, "plan")
        assert docx_package.final_section_orientation(_parts(portrait)[0]) == "portrait"


def test_draft_marks_become_revisions_by_the_author_given_and_no_author_is_built_in():
    marked = [paragraph("Kept ", run("added", "Changed3"), " ", run("removed", "Deleted3"), " ", run("61.2", "CellValueChanged3"), ".")]
    with temporary_folder() as folder:
        source = _document(folder, *marked)
        raises(PostprocessError, "--author", lambda: postprocess(source, os.path.join(folder, "none.docx"), "plan"))
        output = os.path.join(folder, "out.docx")
        counts, authors = postprocess(source, output, "plan", author="Example Author", revision_date="2026-02-03T04:05:06Z")
        document, _, _ = _parts(output)
        assert authors == ["Example Author, draft 3"] and counts["draft_mark_revisions"] == 3
        assert document.count('w:author="Example Author, draft 3" w:date="2026-02-03T04:05:06Z"') == 3
        blocks = docx_package.text_blocks(document, docx_package.VIEW_ACCEPTED)
        assert blocks[0]["text"] == "Kept added  61.2."
        value = [found for found in docx_package.paragraph_runs(docx_package.body_blocks(document)[0].xml) if found.text == "61.2"][0]
        assert value.style == "CellValue" and value.revision == "ins", "a value inside a draft mark stays a CellValue run inside the insertion"


def test_blue_mode_colours_numbered_marks_too():
    # RFAI/postprocess_pln_docx.py defined the blue styles for the unnumbered names only (plan section 2.2).
    with temporary_folder() as folder:
        output = os.path.join(folder, "out.docx")
        postprocess(_document(folder, paragraph(run("added", "Changed3"), run("removed", "Deleted3"))), output, "plan", marks="blue")
        document, styles, _ = _parts(output)
        assert "<w:ins" not in document and 'w:val="Changed3"' in document
        changed = re.search(r'<w:style [^>]*w:styleId="Changed3".*?</w:style>', styles, flags=re.S).group(0)
        deleted = re.search(r'<w:style [^>]*w:styleId="Deleted3".*?</w:style>', styles, flags=re.S).group(0)
        assert '<w:color w:val="0000FF" />' in changed and "<w:strike />" in deleted


def test_the_input_is_never_rewritten_and_no_backup_is_written():
    with temporary_folder() as folder:
        source = _document(folder, paragraph("Text."))
        before = folder_hashes(folder)
        raises(ValueError, "never rewritten in place", lambda: postprocess(source, source, "plan"))
        postprocess(source, os.path.join(folder, "out.docx"), "plan")
        after = folder_hashes(folder)
        assert {name: after[name] for name in before} == before and sorted(set(after) - set(before)) == ["out.docx"]


def test_a_required_step_that_changes_nothing_is_an_error():
    # A Quarto upgrade that changed what the patterns match must fail loudly (plan section 7.1).
    with temporary_folder() as folder:
        plain_styles = STYLES_XML.replace('w:sz w:val="22"', 'w:sz w:val="21"').replace('w:szCs w:val="22"', 'w:szCs w:val="21"') \
            .replace('w:sz w:val="24"', 'w:sz w:val="23"').replace('w:szCs w:val="24"', 'w:szCs w:val="23"')
        source = build_docx(os.path.join(folder, "render.docx"), document_xml(paragraph("Text.")), styles=plain_styles)
        raises(PostprocessError, "body_text_size", lambda: postprocess(source, os.path.join(folder, "out.docx"), "plan"))
        assert not os.path.exists(os.path.join(folder, "out.docx"))


def test_issue_removes_the_cell_value_style():
    with temporary_folder() as folder:
        source = _document(folder, paragraph("There were ", run("40", "CellValue"), " users."))
        draft, issued = os.path.join(folder, "draft.docx"), os.path.join(folder, "issued.docx")
        postprocess(source, draft, "plan")
        postprocess(source, issued, "plan", issue=True)
        draft_document, draft_styles, _ = _parts(draft)
        issued_document, issued_styles, _ = _parts(issued)
        assert 'w:val="CellValue"' in draft_document and 'w:styleId="CellValue"' in draft_styles
        assert "CellValue" not in issued_document and "CellValue" not in issued_styles
        assert docx_package.text_blocks(issued_document)[0]["text"] == "There were 40 users."


def test_a_highlighted_passage_is_highlighted_on_the_run_and_in_its_style():
    # MC, 2026-12-07: a passage kept from the issued text is shown highlighted for the reviewer's decision.
    with temporary_folder() as folder:
        source = _document(folder, paragraph("The effect was larger", run(", possibly for a reason", "Highlight"), "."))
        output = os.path.join(folder, "out.docx")
        counts, _ = postprocess(source, output, "plan")
        document, styles, _ = _parts(output)
        assert counts["highlighted_runs"] == 1
        assert '<w:rStyle w:val="Highlight" /><w:highlight w:val="yellow" />' in document or \
            re.search(r'<w:rStyle w:val="Highlight"\s*/><w:highlight w:val="yellow" />', document), document
        style = re.search(r'<w:style [^>]*w:styleId="Highlight".*?</w:style>', styles, flags=re.S).group(0)
        assert '<w:highlight w:val="yellow" />' in style
        assert docx_package.text_blocks(document)[0]["text"] == "The effect was larger, possibly for a reason."


PICTURE_NAMESPACES = ('xmlns:wp="http://schemas.openxmlformats.org/drawingml/2006/wordprocessingDrawing" '
                      'xmlns:a="http://schemas.openxmlformats.org/drawingml/2006/main" '
                      'xmlns:pic="http://schemas.openxmlformats.org/drawingml/2006/picture"')


def _picture(width_emu, height_emu):
    """A paragraph that holds one inline picture, as pandoc writes one for an image on a line of its own."""
    size = 'cx="%d" cy="%d"' % (width_emu, height_emu)
    return ('<w:p><w:pPr><w:pStyle w:val="BodyText" /></w:pPr><w:r><w:drawing><wp:inline %s><wp:extent %s /><wp:docPr id="1" name="Picture" />'
            '<a:graphic><a:graphicData><pic:pic><pic:spPr><a:xfrm><a:off x="0" y="0" /><a:ext %s /></a:xfrm></pic:spPr></pic:pic>'
            '</a:graphicData></a:graphic></wp:inline></w:drawing></w:r></w:p>' % (PICTURE_NAMESPACES, size, size))


def _sizes(document):
    return re.findall(r'<(wp:extent|a:ext) cx="(\d+)" cy="(\d+)"', document)


def test_a_picture_fills_the_text_width_and_keeps_its_proportions():
    # MC, 2026-12-08: figures are full size for the page. Pandoc writes 5,334,000 EMU (5.83 in) on a 6.5 in column.
    with temporary_folder() as folder:
        source = _document(folder, _picture(5334000, 2667000))
        output = os.path.join(folder, "out.docx")
        counts, _ = postprocess(source, output, "plan", final_section="portrait")
        text_width_emu = profiles.PORTRAIT_TEXT_TWIPS * 635
        assert _sizes(_parts(output)[0]) == [("wp:extent", str(text_width_emu), str(text_width_emu // 2)),
                                             ("a:ext", str(text_width_emu), str(text_width_emu // 2))]
        assert (counts["pictures"], counts["pictures_sized"]) == (1, 1)


def test_a_tall_picture_stops_at_the_height_that_leaves_room_for_its_caption():
    with temporary_folder() as folder:
        source = _document(folder, _picture(4000000, 8000000))
        output = os.path.join(folder, "out.docx")
        postprocess(source, output, "plan", final_section="portrait")
        height_emu = (profiles.LETTER_HEIGHT_TWIPS - 2 * profiles.PAGE_MARGIN_TWIPS - 1440) * 635
        assert _sizes(_parts(output)[0])[0] == ("wp:extent", str(height_emu // 2), str(height_emu))


def test_a_picture_in_a_landscape_final_section_reads_that_section():
    with temporary_folder() as folder:
        source = _document(folder, _picture(5334000, 1333500))
        output = os.path.join(folder, "out.docx")
        postprocess(source, output, "plan", final_section="landscape")
        assert _sizes(_parts(output)[0])[0] == ("wp:extent", str(profiles.LANDSCAPE_TEXT_TWIPS * 635), str(profiles.LANDSCAPE_TEXT_TWIPS * 635 // 4))


def test_a_table_caption_is_kept_with_its_table_and_a_picture_with_the_caption_below_it():
    # MC, 2026-12-08: "Careful with the captions". A table's caption stands above it and a figure's below it.
    with temporary_folder() as folder:
        source = _document(
            folder,
            paragraph("Time in range rose (Figure 1)."),
            _picture(5334000, 2667000), paragraph(run("Figure 1.", bold=True), " Time in range by period."),
            _picture(5334000, 2667000), paragraph(run("Figure 2.", bold=True), " Time below range by period."),
            paragraph(run("Table 1.", bold=True), " Users by filter."), table(TABLE_ROWS),
            paragraph(run("Table 2.", bold=True), " A caption with no table below it."), paragraph("Body text."))
        output = os.path.join(folder, "out.docx")
        counts, _ = postprocess(source, output, "plan")
        document = _parts(output)[0]
        kept = ["picture" if "<w:drawing" in paragraph_xml else "".join(re.findall(r"<w:t\b[^>]*>([^<]*)</w:t>", paragraph_xml))[:8]
                for paragraph_xml in re.findall(r"<w:p\b[^>]*>.*?</w:p>", document, flags=re.S) if "<w:keepNext" in paragraph_xml]
        assert kept == ["picture", "picture", "Table 1."], kept   # the caption of Figure 1 is not chained to the picture of Figure 2
        assert counts["captions_kept_with_what_they_name"] == 3
        assert '<w:pStyle w:val="BodyText" /><w:keepNext />' in document


def test_the_plan_profile_writes_table_text_two_points_below_the_body_and_only_in_tables():
    with temporary_folder() as folder:
        size = '<w:sz w:val="16" /><w:szCs w:val="16" />'
        own_size = '<w:r><w:rPr><w:sz w:val="12" /></w:rPr><w:t xml:space="preserve">note</w:t></w:r>'
        rows = [["Filter", run("Users", bold=True), "Note"], ["All", run("120", style="Highlight"), own_size]]
        output = os.path.join(folder, "out.docx")
        counts, _ = postprocess(_document(folder, paragraph("Body text."), table(rows)), output, "plan")
        document, _, _ = _parts(output)
        body, tables = document.split("<w:tbl>")[0], document.split("<w:tbl>")[1]
        assert counts["table_runs_sized"] == 5 and tables.count(size) == 5 and size not in body
        # a run with no properties gains them; the size follows the bold and precedes the highlight
        assert "<w:r><w:rPr>%s</w:rPr>" % size in tables
        assert "<w:b /><w:bCs />%s</w:rPr>" % size in tables
        assert re.search(r'<w:rStyle w:val="Highlight" />%s<w:highlight w:val="yellow" />' % re.escape(size), tables)
        # a run that states its own size keeps it
        assert own_size in tables
        # the other profiles do not size table text, and the step can be turned off
        for profile in ("tables_landscape", "report"):
            other = os.path.join(folder, profile + ".docx")
            counts, _ = postprocess(_document(folder, table(rows)), other, profile)
            assert "table_runs_sized" not in counts and size not in _parts(other)[0]
        off = os.path.join(folder, "off.docx")
        postprocess(_document(folder, table(rows)), off, "plan", size_the_table_text=False)
        assert size not in _parts(off)[0]


if __name__ == "__main__":
    run_tests([value for name, value in sorted(globals().items()) if name.startswith("test_")], "test_postprocess_profiles")
