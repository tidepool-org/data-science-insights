"""Bold for a significant p-value in a table (house style, MC, 2026-12-04).

A p-value below the significance level is printed bold when it sits in a table, and never
when it sits in a sentence. The tools set the bold: nobody types it. This module holds
the level, the reading of a raw p-value, and the Markdown that makes a printed value bold.
`cells.py` decides which printed values are in a table and records each bold in the sidecar.

The judgement is made on the raw text of the source file and never on the printed text: a
value that prints as "<0.001", or that rounds to the level, is judged by the number the
analysis wrote.

Standard library only, Python 3.9 syntax.
"""

import re

from report.formats import NUMBER, is_number, to_number

# ---------------------------------------------------------------- constants

# The significance level of the house: a p-value strictly below it is significant. It is the one
# typed threshold. The p-value crossing class of a data refresh (change_classes.py) reads the
# same constant, and a reference or a table overrides it with the level its analysis used
# (`alpha=` on a reference, `significance_level=` on a table).
SIGNIFICANCE_LEVEL = 0.05

P_VALUE_KIND = "p_value"

# What the sidecar column `bold_significant` holds for a printed value: why it is bold, or nothing.
BOLD_FOR_ITS_OWN_P_VALUE = "cell"    # the value is a p-value below the level
BOLD_FOR_ITS_ROW = "row"             # the value sits in a row a table emphasises (`bold_rows=`)
NOT_BOLD = ""

# The forms a raw p-value takes in a source file. A file of record may hold the p-value as a
# string: "p=0.043" states the value, and "<0.001" or "p<0.001" states only a bound above it.
# Any other text ("N/A", "NS", ">0.05", an empty cell) is a p-value that cannot be judged, and a
# p-value that cannot be judged is not significant.
STATED_P_VALUE = re.compile(r"^(?:p ?= ?)?(?P<value>%s)$" % NUMBER)
P_VALUE_BELOW_A_BOUND = re.compile(r"^(?:p ?)?< ?(?P<bound>%s)$" % NUMBER)
# A stated p-value in the printed scientific form, "1.93×10⁻¹¹": an analysis or a section's derived file
# may hold a very small p-value this way (MC, 2026-12-08: such values printed without bold in a table).
SUPERSCRIPT_DIGITS = str.maketrans("⁰¹²³⁴⁵⁶⁷⁸⁹⁻", "0123456789-")
P_VALUE_TIMES_A_POWER_OF_TEN = re.compile(r"^(?:p ?= ?)?(?P<mantissa>\d+(?:\.\d+)?) ?× ?10(?P<exponent>⁻?[⁰¹²³⁴⁵⁶⁷⁸⁹]+)$")

MARKDOWN_BOLD = "**"


class SignificanceLevelError(ValueError):
    """A significance level that is not a number strictly between 0 and 1."""


# ---------------------------------------------------------------- the judgement


def check_level(level):
    """Return the level as a float, or raise when it is not a number strictly between 0 and 1."""
    if isinstance(level, bool) or not isinstance(level, (int, float)) or not 0 < level < 1:
        raise SignificanceLevelError("a significance level is a number strictly between 0 and 1, got %r" % (level,))
    return float(level)


def is_significant(raw_value, level=SIGNIFICANCE_LEVEL):
    """Whether the raw text of one p-value says the p-value is strictly below the level.

    A stated value, in plain or printed scientific form ("1.93×10⁻¹¹"), is compared with the level as a number. A bound ("<0.001") is
    significant when the bound itself is at or below the level, because every p-value
    under the bound is then under the level. A value that is missing, is not a number, is
    not a number of one of the forms above, or is negative is not significant.
    """
    text = (raw_value or "").strip()
    stated = STATED_P_VALUE.match(text)
    if stated is not None:
        p_value = to_number(stated.group("value"))
        return 0 <= p_value < level
    power = P_VALUE_TIMES_A_POWER_OF_TEN.match(text)
    if power is not None:
        p_value = float(power.group("mantissa")) * 10 ** int(power.group("exponent").translate(SUPERSCRIPT_DIGITS))
        return 0 <= p_value < level
    below = P_VALUE_BELOW_A_BOUND.match(text)
    if below is not None:
        bound = to_number(below.group("bound"))
        return 0 < bound <= level
    if is_number(text):          # a spelling float() reads and NUMBER does not, such as ".03" or "nan"
        p_value = to_number(text)
        return 0 <= p_value < level
    return False


# ---------------------------------------------------------------- the Markdown


def bold(markdown):
    """Wrap printed Markdown in bold. Empty text stays empty, and text that is already bold is
    left as it is, so two reasons for bold never write four asterisks."""
    if not markdown or (markdown.startswith(MARKDOWN_BOLD) and markdown.endswith(MARKDOWN_BOLD) and len(markdown) > 2 * len(MARKDOWN_BOLD)):
        return markdown
    return MARKDOWN_BOLD + markdown + MARKDOWN_BOLD
