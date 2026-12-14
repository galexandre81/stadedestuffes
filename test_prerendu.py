"""
test_prerendu.py
Fabrication du site (`redesign/build/prerender.mjs`) sur une petite photo de
la base (`redesign/build/base-exemple.json`), à une date fixe.

Le pré-rendu a besoin de Node, des outils installés (`npm install` dans
redesign/) et du JSX compilé (`npm run build`). Sans eux, les tests sont ignorés.

Usage : python -m pytest test_prerendu.py -v
"""

from __future__ import annotations

import json
import re
import shutil
import subprocess
from pathlib import Path

import pytest

SITE = Path("redesign").resolve()
NODE = shutil.which("node")
READY = NODE is not None and (SITE / "node_modules" / "react-dom").is_dir() and (SITE / "app.js").is_file()
pytestmark = pytest.mark.skipif(not READY, reason="Node, npm install ou npm run build manquant : pré-rendu ignoré")


def build(out: Path, date: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        [NODE, "build/prerender.mjs", "--out", str(out), "--base", "build/base-exemple.json", "--date", date],
        cwd=SITE, capture_output=True, text=True, encoding="utf-8")


@pytest.fixture(scope="module")
def site(tmp_path_factory) -> Path:
    out = tmp_path_factory.mktemp("site")
    done = build(out, "2026-12-14")
    assert done.returncode == 0, done.stderr
    return out


def text(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def root_text(html: str) -> str:
    """Texte lisible sans JavaScript, dans <div id="root">."""
    body = html[html.index('<div id="root">'):]
    body = re.sub(r"<script[\s\S]*?</script>", "", body)
    return re.sub(r"<[^>]+>", " ", body)


class TestHome:
    def test_calendar_is_in_the_html(self, site):
        words = root_text(text(site / "index.html"))
        assert "SAMSE National Tour Biathlon — Étape 2" in words
        assert "FIS Tour de Ski 2027" in words

    def test_rows_link_to_event_pages(self, site):
        html = text(site / "index.html")
        assert 'href="evenements/tour-de-ski-2027/"' in html
        assert 'href="evenements/samse-tour-saut-a-ski-2027-01-17/"' in html

    def test_snapshot_loads_before_the_data_script(self, site):
        html = text(site / "index.html")
        assert html.index("snapshot.js") < html.index('src="data.js')

    def test_upcoming_events_are_declared_to_search_engines(self, site):
        html = text(site / "index.html")
        blocks = [json.loads(b) for b in re.findall(r'<script type="application/ld\+json">([\s\S]*?)</script>', html)]
        lists = [b for b in blocks if b.get("@type") == "ItemList"]
        assert len(lists) == 1
        names = [item["item"]["name"] for item in lists[0]["itemListElement"]]
        assert "FIS Tour de Ski 2027 — Coupe du monde" in names
        assert all(item["item"]["@type"] == "SportsEvent" for item in lists[0]["itemListElement"])


class TestEventPages:
    def test_highlight_page(self, site):
        html = text(site / "evenements" / "tour-de-ski-2027" / "index.html")
        assert "<title>Tour de Ski 2027 aux Rousses : programme, dates et accès · Les Tuffes</title>" in html
        assert '<link rel="canonical" href="https://stadedestuffes.fr/evenements/tour-de-ski-2027/" />' in html
        assert '<base href="/" />' in html
        assert "index, follow" in html
        assert "Sprint classique" in root_text(html)

    def test_highlight_page_gives_hours_tickets_and_access(self, site):
        html = text(site / "evenements" / "tour-de-ski-2027" / "index.html")
        words = re.sub(r"\s+", " ", root_text(html))
        assert "Qualifications 11 h 45 – 12 h 45" in words
        assert "Admis · sur billet" in words
        assert "accès libre" not in words
        assert "15 € la journée" in words
        assert "au départ des Jouvencelles" in words
        assert "relevées le 14 décembre 2026" in words
        assert 'href="https://www.worldcupstationdesrousses.fr/billetterie/"' in html

    def test_highlight_page_declares_times_and_prices(self, site):
        html = text(site / "evenements" / "tour-de-ski-2027" / "index.html")
        blocks = [json.loads(b) for b in re.findall(r'<script type="application/ld\+json">([\s\S]*?)</script>', html)]
        event = next(d for b in blocks for d in b.get("@graph", [b]) if d.get("@type") == "SportsEvent")
        assert event["startDate"] == "2027-01-01T11:45:00+01:00"
        assert event["endDate"] == "2027-01-03T16:20:00+01:00"
        assert event["isAccessibleForFree"] is False
        assert [o["price"] for o in event["offers"]] == ["15.00", "24.00", "32.00"]
        assert [s["startDate"] for s in event["subEvent"]] == [
            "2027-01-01T11:45:00+01:00", "2027-01-02T10:15:00+01:00", "2027-01-03T13:15:00+01:00"]

    def test_free_event_keeps_its_wording(self, site):
        html = text(site / "evenements" / "la-transju-jeunes-ski-de-fond-2027-01-19" / "index.html")
        words = root_text(html)
        assert "Admis · accès libre" in words
        assert "sur billet" not in words
        assert '"offers"' not in html

    def test_past_event_is_kept_out_of_search_engines(self, site):
        html = text(site / "evenements" / "samse-tour-saut-a-ski-2026-12-13" / "index.html")
        assert 'content="noindex, follow"' in html

    def test_two_events_with_the_same_name_have_two_pages(self, site):
        assert (site / "evenements" / "samse-tour-saut-a-ski-2026-12-13" / "index.html").is_file()
        assert (site / "evenements" / "samse-tour-combine-nordique-2026-12-13" / "index.html").is_file()

    def test_earlier_seasons_have_no_page(self, site):
        assert not list((site / "evenements").glob("fesa-cup-premanon*"))


class TestStadiumPage:
    def test_questions_are_in_the_html_and_declared(self, site):
        html = text(site / "le-stade.html")
        question = "Quelles compétitions internationales ont eu lieu au stade des Tuffes ?"
        assert question in root_text(html)
        assert html.count(question) >= 2  # dans la page et dans les données pour les moteurs
        words = re.sub(r"\s+", " ", root_text(html))
        assert "Coupe du monde féminine de saut à ski" in words
        assert "inauguré le 5 octobre 2019" in words


class TestGeneratedFiles:
    def test_sitemap_lists_upcoming_events_only(self, site):
        xml = text(site / "sitemap.xml")
        assert "<loc>https://stadedestuffes.fr/le-stade.html</loc>" in xml
        assert "<loc>https://stadedestuffes.fr/evenements/tour-de-ski-2027/</loc>" in xml
        assert "samse-tour-saut-a-ski-2026-12-13" not in xml
        assert "404.html" not in xml

    def test_calendar_feed(self, site):
        ics = text(site / "calendrier.ics")
        assert ics.count("BEGIN:VEVENT") == len(list((site / "evenements").iterdir()))
        assert "UID:tour-de-ski-2027@stadedestuffes.fr" in ics

    def test_llms_file(self, site):
        llms = text(site / "llms.txt")
        assert llms.startswith("# Les Tuffes")
        assert "https://stadedestuffes.fr/evenements/tour-de-ski-2027/" in llms

    def test_llms_file_gives_the_highlight_programme(self, site):
        llms = text(site / "llms.txt")
        assert "vendredi 1er janvier : Sprint classique" in llms
        assert "Billets : 15 € la journée" in llms

    def test_scripts_are_stamped(self, site):
        html = text(site / "le-stade.html")
        assert re.search(r'<script src="stade\.js\?v=[0-9a-f]{8}"></script>', html)
        assert re.search(r'href="styles\.css\?v=[0-9a-f]{8}"', html)


class TestOffSeason:
    def test_highlight_keeps_its_page_after_the_season(self, tmp_path):
        done = build(tmp_path, "2027-08-01")
        assert done.returncode == 0, done.stderr
        pages = sorted(p.name for p in (tmp_path / "evenements").iterdir())
        assert pages == ["tour-de-ski-2027"]


def test_in_place_build_is_refused_outside_ci(monkeypatch):
    monkeypatch.delenv("CI", raising=False)
    done = subprocess.run([NODE, "build/prerender.mjs", "--base", "build/base-exemple.json"],
                          cwd=SITE, capture_output=True, text=True, encoding="utf-8")
    assert done.returncode == 1
    assert "refusé" in done.stderr
