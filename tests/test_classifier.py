"""Runs the title classifier exactly as 03_silver_clean.py defines it."""
import contextlib
import io
import pathlib

import pytest

NOTEBOOK = (pathlib.Path(__file__).parent.parent
            / "notebooks" / "03_silver_clean.py")


def load_classifier():
    text = NOTEBOOK.read_text(encoding="utf-8")
    start = text.index("# MAGIC %md ## Classification patterns")
    end = text.index("# MAGIC %md ## Parse and classify")
    ns = {}
    # the notebook cell asserts its own CASES while it runs
    with contextlib.redirect_stdout(io.StringIO()):
        exec(compile(text[start:end], str(NOTEBOOK), "exec"), ns)
    return ns


NS = load_classifier()


@pytest.mark.parametrize("title,expected", NS["CASES"])
def test_notebook_cases(title, expected):
    assert NS["classify"](title) == expected


def test_published_families_all_have_a_rule():
    assert set(NS["KEEP"]) <= {family for family, _ in NS["ORDER"]}


def test_published_families_are_listed_once():
    assert len(NS["KEEP"]) == len(set(NS["KEEP"]))


def test_every_published_family_has_a_test_case():
    assert set(NS["KEEP"]) <= {expected for _, expected in NS["CASES"]}


def test_employer_branding_is_not_a_brand_family():
    assert "employer branding" not in NS["BRAND_FAMILIES"]
    assert "employer branding" in NS["MARKETING_FAMILIES"]
