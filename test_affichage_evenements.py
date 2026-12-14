"""
test_affichage_evenements.py
Mise en forme des épreuves à l'affichage (`redesign/event-format.js`).

Le fichier est du JavaScript sans dépendance : on le fait tourner par Node.
Sans Node sur la machine, les tests sont ignorés.

Usage : python -m pytest test_affichage_evenements.py -v
"""

from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path

import pytest

NODE = shutil.which("node")
pytestmark = pytest.mark.skipif(NODE is None, reason="Node absent : tests d'affichage ignorés")

MODULE = Path("redesign/event-format.js").resolve().as_posix()


def call(function: str, *args):
    """Appelle une fonction de event-format.js et renvoie son résultat."""
    script = (
        f"const f = require({json.dumps(MODULE)});"
        f"const out = f[{json.dumps(function)}](...{json.dumps(list(args), ensure_ascii=False)});"
        "process.stdout.write(JSON.stringify(out === undefined ? null : out));"
    )
    done = subprocess.run([NODE, "-e", script], capture_output=True, text=True,
                          encoding="utf-8", check=True)
    return json.loads(done.stdout)


class TestCleanTitle:
    @pytest.mark.parametrize("raw, title, venue", [
        ("BIATHLON REGIONAL – CHALLENGE DES MONTS DE JOUX (STADE DES TUFFES)",
         "Biathlon Régional – Challenge des Monts de Joux", None),
        ("LA TRAVERSEE DU MASSACRE (PREMANON)", "La Traversée du Massacre", None),
        ("SAMSE BIATHLON NATIONAL TOUR 3 – REGIONAL EVENT (LES TUFFES)",
         "SAMSE Biathlon National Tour 3 – Regional Event", None),
        ("BIATH'LISON (STADE NORDIQUE DES TUFFES)", "Biath'Lison", None),
        ("BIATHLON REGIONAL U15 (STADE DES TUFFES)", "Biathlon Régional U15", None),
        ("SAMSE TOUR (Les TUFFES)", "SAMSE Tour", None),
        ("FESA CUP (Stade des Tuffes)", "FESA Cup", None),
        ("CHALLENGE JEAN-MARC BRAUD (LES ROUSSES ou REPLI LES TUFFES)",
         "Challenge Jean-Marc Braud", "Les Rousses, ou repli aux Tuffes"),
        ("SAMSE NATIONAL TOUR 6 (LAMOURA – LES TUFFES)", "SAMSE National Tour 6", "Lamoura – Les Tuffes"),
        ("LA TRANSJU'JEUNES (MATIN) (LES ROUSSES ou REPLI LES TUFFES)",
         "La Transju'Jeunes (matin)", "Les Rousses, ou repli aux Tuffes"),
    ])
    def test_shouted_titles_are_rewritten(self, raw, title, venue):
        out = call("cleanTitle", raw)
        assert out["title"] == title
        assert out["venueNote"] == venue

    @pytest.mark.parametrize("raw", [
        "SAMSE National Tour Biathlon — Étape 2",
        "FIS Tour de Ski 2027 — Coupe du monde",
        "Sprint Classique Les Tuffes",
    ])
    def test_written_titles_are_left_alone(self, raw):
        assert call("cleanTitle", raw)["title"] == raw


class TestCodes:
    @pytest.mark.parametrize("notes, expected", [
        ("Type d'épreuves : FFS-BIATH-RMJ",
         "Épreuve régionale de biathlon (Massif jurassien), inscrite au calendrier de la FFS."),
        ("Type d’épreuves : FFS-FOND-NA",
         "Épreuve nationale de ski de fond, inscrite au calendrier de la FFS."),
        ("Type d'épreuves : FIS-FOND-INT",
         "Épreuve internationale de ski de fond, inscrite au calendrier de la FIS."),
        ("Type d'épreuves : FFS-CN-NA",
         "Épreuve nationale de combiné nordique, inscrite au calendrier de la FFS."),
    ])
    def test_federation_codes_become_sentences(self, notes, expected):
        assert call("describeCode", notes) == expected

    def test_plain_text_is_not_a_code(self):
        assert call("describeCode", "Étape inaugurale du Tour de Ski") is None


class TestNotes:
    def test_code_only_note(self):
        out = call("classifyNotes", {"title": "X", "notes": "Type d'épreuves : FFS-SAUT-NA"})
        assert out["kind"] == "code"

    def test_note_repeating_the_title_is_dropped(self):
        out = call("classifyNotes", {"title": "CHALLENGE GROSPIRON (STADE DES TUFFES)",
                                     "notes": "CHALLENGE GROSPIRON (STADE DES TUFFES)"})
        assert out["kind"] is None

    def test_table_extract_is_flagged_raw(self):
        out = call("classifyNotes", {"title": "X", "notes":
                   "19–20/12/2026 SC du Grandvaux LES TUFFES (MJ) SAMSE NATIONAL TOUR U17-U19"})
        assert out["kind"] == "brut"

    def test_sentence_is_kept(self):
        out = call("classifyNotes", {"title": "X", "notes":
                   "Première étape sur neige de la saison pour les U17."})
        assert out == {"kind": "texte", "text": "Première étape sur neige de la saison pour les U17."}

    def test_shorten_cuts_between_words(self):
        text = "Sprint classique ouvert des U11 aux Seniors, annoncé au calendrier de saison de Haut-Jura Ski."
        out = call("shorten", text, 60)
        assert out.endswith("…") and len(out) <= 61
        assert text.startswith(out[:-1])
        assert text[len(out) - 1] in " ,"


class TestSentenceTitles:
    def test_an_article_sentence_is_not_an_event_name(self):
        assert call("looksLikeSentence",
                    "L'hiver, le SAMSE National Tour enchaîne six étapes entre Bessans et Les Tuffes. Finale à ") is True

    def test_a_long_event_name_passes(self):
        assert call("looksLikeSentence",
                    "CHALLENGE REGIONAL MJ DE BIATHLON – COUPE DE FRANCE HANDI (STADE NORDIQUE DES TUFFES)") is False


class TestPresentEvent:
    def test_confirmed_events_keep_their_wording(self):
        ev = {"confirmed": True, "title": "FIS Tour de Ski 2027 — Coupe du monde", "notes": "Étape inaugurale."}
        out = call("presentEvent", ev)
        assert out["title"] == ev["title"] and out["notes_kind"] == "texte"

    def test_scraped_event(self):
        ev = {"title": "CHALLENGE JEAN-MARC BRAUD (LES ROUSSES ou REPLI LES TUFFES)",
              "notes": "Type d'épreuves : FFS-FOND-RMJ", "source_name": "FFS calendrier"}
        out = call("presentEvent", ev)
        assert out["title"] == "Challenge Jean-Marc Braud"
        assert out["title_raw"] == ev["title"]
        assert out["venue_note"] == "Les Rousses, ou repli aux Tuffes"
        assert out["notes_kind"] == "code"
        assert out["source_label"] == "le calendrier de la FFS"

    def test_latest_update(self):
        events = [{"updated_at": "2026-10-29T15:28:00"}, {"updated_at": "2026-12-08T05:22:00"}, {}]
        assert call("latestUpdate", events) == "2026-12-08T05:22:00"


class TestEventSlug:
    def test_title_and_date(self):
        ev = {"title": "SAMSE National Tour Biathlon — Étape 2", "sport": "Biathlon", "date_start": "2026-12-19"}
        assert call("eventSlug", ev) == "samse-national-tour-biathlon-etape-2-2026-12-19"

    def test_sport_is_added_when_the_title_does_not_say_it(self):
        saut = {"title": "SAMSE Tour", "sport": "Saut à ski", "date_start": "2027-01-17"}
        combine = {"title": "SAMSE Tour", "sport": "Combiné nordique", "date_start": "2027-01-17"}
        assert call("eventSlug", saut) == "samse-tour-saut-a-ski-2027-01-17"
        assert call("eventSlug", saut) != call("eventSlug", combine)

    def test_unpublished_day_keeps_the_month_only(self):
        ev = {"title": "FESA Cup", "sport": "Ski de fond", "date_start": "2027-01-09", "date_tbd": True}
        assert call("eventSlug", ev) == "fesa-cup-ski-de-fond-2027-01"

    def test_fixed_address_wins_over_the_title(self):
        ev = {"title": "FIS Tour de Ski 2027 — Coupe du monde", "sport": "Ski de fond",
              "date_start": "2027-01-01", "slug": "tour-de-ski-2027"}
        assert call("eventSlug", ev) == "tour-de-ski-2027"
        assert call("eventUrl", ev) == "https://stadedestuffes.fr/evenements/tour-de-ski-2027/"


class TestAgenda:
    EVENT = {"title": "FIS Tour de Ski 2027 — Coupe du monde", "sport": "Ski de fond",
             "date_start": "2027-01-01", "date_end": "2027-01-03", "slug": "tour-de-ski-2027",
             "organizer": "FIS & Jura Ski Events", "notes_kind": "texte",
             "notes_text": "Sprint, mass-start; poursuite."}

    def ics(self, events):
        return call("icsCalendar", events, {"stamp": "2026-12-14T10:00:00.000Z", "name": "Stade des Tuffes"})

    def test_all_day_event_ends_the_day_after(self):
        text = self.ics([self.EVENT])
        assert "DTSTART;VALUE=DATE:20270101\r\n" in text
        assert "DTEND;VALUE=DATE:20270104\r\n" in text
        assert "UID:tour-de-ski-2027@stadedestuffes.fr\r\n" in text
        assert "DTSTAMP:20261214T100000Z\r\n" in text

    def test_special_characters_are_escaped_and_lines_folded(self):
        text = self.ics([self.EVENT])
        unfolded = text.replace("\r\n ", "")
        assert r"Sprint\, mass-start\; poursuite." in unfolded
        assert all(len(line.encode("utf-8")) <= 75 for line in text.split("\r\n"))
        assert text.startswith("BEGIN:VCALENDAR\r\n") and text.endswith("END:VCALENDAR\r\n")

    def test_event_without_a_published_day_is_left_out(self):
        text = self.ics([dict(self.EVENT, date_tbd=True)])
        assert "BEGIN:VEVENT" not in text

    def test_google_calendar_link(self):
        url = call("googleCalendarUrl", self.EVENT)
        assert url.startswith("https://calendar.google.com/calendar/render?action=TEMPLATE")
        assert "dates=20270101%2F20270104" in url
