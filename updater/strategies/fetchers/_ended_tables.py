"""Tables, files and indicators that the publisher ENDED while we still hold rows of them.

THE RULE. When the publisher answers a request for something of which we hold rows with a 404, a 403, another bad
status or an empty body, that is never "no data". Tally.missing_unit names it and the pass is `partial`. A thing that
the publisher ended for good would then keep its source partial for ever, so a person can write it here. After that a
missing answer for it is not an error: its stored rows stay, the note of the pass counts it and
the log names it.

WHAT THE LIST DOES NOT EXCUSE. A thing whose metadata comes, and whose data query is refused, is not ended: the
publisher still has it and we do not get it. Tally.missing_unit(refused=True) never asks this list.

EACH ENTRY ENDS. It has a date to look again, at most 400 days after the last look. From that date the name is
missing as every other one, the pass is partial and says that the entry is old, until a person looks and writes the
new dates. The sources have DIFFERENT dates, so that they do not become partial on one day.

A name is written here only in a reviewed change, with the date on which a person looked and what that person saw.
No program writes it. The list is asked only after a missing answer. So when the publisher serves the thing again, it
is read as every other one, whatever this list says.

    ENDED = {source_id: {name: (date looked, evidence, date to look again)}}

`name` is the name that the fetcher gives to Tally.missing_unit: the words before ": " in the note of the pass.
"""
from __future__ import annotations

import datetime as _dt

ENDED: dict[str, dict[str, tuple[str, str, str]]] = {
    "ssb": dict.fromkeys((
        "Arealstat11 Arealstat12 Arealstat20 Arealstat21 Arealstat22 Arealstat24 Arealstat25 Arealstat27 "
        "Arealstat28 Arealstat29 Arealstat31 Arealstat32 Boforhold01 Boforhold04 Boforhold05 Boforhold06 "
        "Boforhold07 Boforhold08 Boforhold09 Boforhold10 Boforhold12 Boforhold14 Boforhold16 Boforhold17 "
        "Boforhold18 Boforhold21 Boforhold22 Boforhold23 Boforhold24 Boforhold25 Boforhold26 Boforhold27 "
        "Boforhold29 Boforhold30 Boforhold31 Boforhold32 Boforhold33 Boforhold34 Boforhold35 Boforhold36 "
        "Boforhold37 Boforhold38 SameElevSkoleslag ").split(),
        ("2026-12-23", "not in the list of all 7,847 tables of Statistics Norway; each asked: 400 at api/v0, and "
                       "404 'Non-existent table' at pxwebapi/v2", "2027-12-08")),
    "stat_slovenia": dict.fromkeys((
        "0301955S 2281205S 2281206S 2281211S 2281212S 2281213S 2281221S 2281222S 2281223S 2281231S 2281232S "
        "2281233S 2281234S 2281241S 2281242S 2281243S 2281251S 2281252S 2281253S 2281254S 2281255S 2281256S "
        "2281257S 2281258S 2281264S 2281265S 2281266S 2281267S 2281268S 2281272S 2281274S 2281275S 2281276S "
        "2281277S 2281278S AA_SYNONIMS H197S ").split(),
        ("2026-12-23", "not in the list of all 4,910 tables of the Slovenian office (SiStatData); each asked: 400, "
                       "while listed tables answer 200", "2027-06-23")),
    "stat_latvia": dict.fromkeys((
        "LV:OSP_PUB:ENT:UF:UFR:UFR070 LV:OSP_PUB:POP:MB:MBI:MBI010 LV:OSP_PUB:POP:MB:MBI:MBI020 "
        "LV:OSP_PUB:POP:MB:MBI:MBI030 LV:OSP_PUB:POP:MB:MBI:MBI040 LV:OSP_PUB:POP:MB:MBI:MBI050 "
        "LV:OSP_PUB:POP:MB:MBI:MBI060 LV:OSP_PUB:POP:MB:MBI:MBI070 LV:OSP_PUB:POP:MB:MBI:MBI080 "
        "LV:OSP_PUB:POP:MB:MBI:MBI090 LV:OSP_PUB:POP:MB:MBI:MBI100 LV:OSP_PUB:POP:MB:MBI:MBI110 "
        "LV:OSP_PUB:POP:MB:MBI:MBI120 LV:OSP_PUB:POP:MB:MBI:MBI130 LV:OSP_PUB:POP:MB:MBI:MBI140 "
        "LV:OSP_PUB:POP:MB:MBI:MBI150 LV:OSP_PUB:POP:MB:MBP:MBP010 LV:OSP_PUB:POP:MB:MBP:MBP020 ").split(),
        ("2026-12-23", "not in the lists of all 2,506 tables of the Latvian office (OSP_PUB, OSP_OD); each asked: "
                       "400, while listed tables answer 200", "2027-03-24")),
    # Not a rename: SDGODA01 follows it, in current US$, and that is another measure. Its values never go under
    # the old ids. The five other empty indicators of who_sdg are NOT here: see who_sdg.py.
    "who_sdg": {"SDGODA": ("2026-12-23", "WHO serves 0 rows; its page of indicators has only the successor SDGODA01, per "
                                         "capita in current US$; SDGODA was in constant 2014 US$", "2027-09-22")},
}
MAX_DAYS = 400


def state(source: str, name: str) -> str | None:
    """"ended", "look again" for an entry whose date has come, or None for a name that is not in the list."""
    entry = ENDED.get(source, {}).get(name)
    if entry is None:
        return None
    return "look again" if _dt.date.today() >= _dt.date.fromisoformat(entry[2]) else "ended"


def check(ended: dict) -> None:
    """Raise ValueError and name each entry without a real date or without evidence. Called at import, so a list that
    cannot be read stops the fetchers and does not excuse anything."""
    bad = []
    for source, names in ended.items():
        for name, entry in names.items():
            try:
                looked, evidence, again = entry
                days = (_dt.date.fromisoformat(again) - _dt.date.fromisoformat(looked)).days
                if _dt.date.fromisoformat(looked) > _dt.date.today():
                    bad.append(f"{source} {name}: the date {looked} is in the future")
                if not 0 < days <= MAX_DAYS:
                    bad.append(f"{source} {name}: look again 1 to {MAX_DAYS} days after {looked}, not on {again}")
                if len(evidence.strip()) < 40:
                    bad.append(f"{source} {name}: say what was seen, and where")
            except (TypeError, ValueError, AttributeError):
                bad.append(f"{source} {name}: the entry must be (YYYY-MM-DD, evidence, YYYY-MM-DD)")
    if bad:
        raise ValueError("list of ended tables refused: " + "; ".join(bad))


check(ENDED)
