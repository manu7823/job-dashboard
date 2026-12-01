import ast
import pathlib
import sys

ROOT = pathlib.Path(__file__).parent.parent
sys.path.insert(0, str(ROOT / "src"))

from matcher import evaluate, extract
from skills_dictionary import SKILLS


def test_notebook_dictionary_matches_src():
    text = (ROOT / "notebooks" / "04_skills_extract.py").read_text(
        encoding="utf-8")
    found = [ast.literal_eval(node.value)
             for node in ast.parse(text).body
             if isinstance(node, ast.Assign)
             and node.targets[0].id == "SKILLS"]
    assert found == [SKILLS]


def test_brand_skills_english():
    txt = "Own our brand strategy and raise brand awareness"
    assert set(extract(txt)) == {"brand_strategy", "brand_awareness"}


def test_brand_skills_german_with_and_without_umlaut():
    assert extract("Erfahrung in der Markenführung") == ["brand_management"]
    assert extract("Erfahrung in der Markenfuehrung") == ["brand_management"]


def test_fire_safety_is_not_a_brand_skill():
    assert extract("Brandschutz und Brandmeldeanlagen") == []


def test_seo_and_sea_are_separate():
    assert set(extract("Erfahrung mit SEO/SEA")) == {"seo", "sea"}


def test_the_ocean_is_not_sea():
    assert "sea" not in extract("Our office by the sea")


def test_excel_the_verb_is_not_a_tool():
    assert "excel" not in extract("You excel in a fast-paced team")


def test_excel_the_tool_is_matched():
    assert extract("Sicher in MS Excel") == ["excel"]


def test_content_marketing_is_not_cms():
    assert extract("Content Marketing") == ["content_marketing"]


def test_german_posting():
    txt = ("Für diese Rolle bringst du Erfahrung mit HubSpot, Canva "
           "und Google Analytics mit")
    assert set(extract(txt)) == {"hubspot", "canva", "google_analytics"}


def test_generative_ki_inflected():
    assert extract("Erfahrung mit generativer KI") == ["genai"]


def test_empty_input():
    assert extract("") == []
    assert extract(None) == []


def test_no_duplicates_returned():
    assert extract("Canva, canva, CANVA").count("canva") == 1


def test_result_is_sorted():
    out = extract("TikTok, Canva, HubSpot")
    assert out == sorted(out)


def test_evaluate_perfect_score():
    rows = [{"description": "We use HubSpot and Canva",
             "skills_true": "hubspot;canva"}]
    r = evaluate(rows)
    assert r["precision"] == 1.0
    assert r["recall"] == 1.0


def test_evaluate_catches_a_miss():
    rows = [{"description": "We use HubSpot",
             "skills_true": "hubspot;canva"}]
    assert evaluate(rows)["recall"] < 1.0
