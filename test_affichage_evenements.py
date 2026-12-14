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
