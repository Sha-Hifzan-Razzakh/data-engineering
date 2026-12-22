"""Build ``labelled_pairs.csv``: 200 synthetic, hand-labelled candidate pairs (E1-PR-34).

The labels are true by construction, not from a reviewer looking at real data:

- ``match`` pairs are two spellings of one institution's name that the sources really
  produce: case, punctuation, ``N.A.`` vs ``National Association``, ``&`` vs ``AND``, legal
  suffixes (Inc, LLC, PJSC), trade-name prefixes and one-letter typos;
- ``no_match`` pairs are different institutions that block together because they share
  their first token (First National Bank of X vs of Y, Emirates NBD vs Emirates Islamic),
  plus a few unrelated names.

The names are the fixture names used across P5's tests plus well-known US banks and Dubai
developers and broker offices. Regenerate with ``python tests/e1/p5/fixtures/
build_labelled_pairs.py``; the output is deterministic.
"""

from __future__ import annotations

import csv
from pathlib import Path

OUT = Path(__file__).with_name("labelled_pairs.csv")

# name, country, region, city
Side = tuple[str, str, str | None, str | None]

# (source, name variant A) / (source, name variant B) of the same institution.
US_BANKS: list[tuple[str, str, str, list[tuple[str, str]]]] = [
    # legal name, region, city, [(source, variant), ...]
    (
        "Wells Fargo Bank, National Association",
        "SD",
        "SIOUX FALLS",
        [
            ("gleif", "WELLS FARGO BANK, NATIONAL ASSOCIATION"),
            ("gleif", "Wells Fargo Bank, N.A."),
            ("cfpb", "WELLS FARGO BANK NA"),
            ("fdic", "Wells Fargo Bank NA"),
        ],
    ),
    (
        "JPMorgan Chase Bank, National Association",
        "OH",
        "COLUMBUS",
        [
            ("gleif", "JPMORGAN CHASE BANK, N.A."),
            ("cfpb", "JPMORGAN CHASE BANK NA"),
            ("gleif", "JPMorgan Chase Bank N.A."),
        ],
    ),
    (
        "Bank of America, National Association",
        "NC",
        "CHARLOTTE",
        [
            ("gleif", "BANK OF AMERICA, N.A."),
            ("cfpb", "BANK OF AMERICA NATIONAL ASSOCIATION"),
            ("gleif", "Bank of America N.A."),
        ],
    ),
    (
        "Citibank, N.A.",
        "SD",
        "SIOUX FALLS",
        [
            ("gleif", "CITIBANK, NATIONAL ASSOCIATION"),
            ("cfpb", "CITIBANK NA"),
            ("gleif", "Citibank N.A."),
        ],
    ),
    (
        "U.S. Bank National Association",
        "OH",
        "CINCINNATI",
        [
            ("gleif", "U.S. BANK NATIONAL ASSOCIATION"),
            ("cfpb", "US BANK NATIONAL ASSOCIATION"),
            ("gleif", "U.S. Bank N.A."),
        ],
    ),
    (
        "PNC Bank, National Association",
        "DE",
        "WILMINGTON",
        [
            ("gleif", "PNC BANK, N.A."),
            ("cfpb", "PNC BANK NA"),
            ("gleif", "PNC Bank National Association"),
        ],
    ),
    (
        "Truist Bank",
        "NC",
        "CHARLOTTE",
        [("gleif", "TRUIST BANK"), ("cfpb", "Truist Bank."), ("gleif", "Truist Bank Inc")],
    ),
    (
        "Capital One, National Association",
        "VA",
        "MC LEAN",
        [
            ("gleif", "CAPITAL ONE, N.A."),
            ("cfpb", "CAPITAL ONE NATIONAL ASSOCIATION"),
            ("gleif", "Capital One N.A."),
        ],
    ),
    (
        "TD Bank, N.A.",
        "DE",
        "WILMINGTON",
        [
            ("gleif", "TD BANK, NATIONAL ASSOCIATION"),
            ("cfpb", "TD BANK NA"),
            ("gleif", "TD Bank NA"),
        ],
    ),
    (
        "Goldman Sachs Bank USA",
        "NY",
        "NEW YORK",
        [
            ("gleif", "GOLDMAN SACHS BANK USA"),
            ("cfpb", "Goldman Sachs Bank U.S.A."),
            ("gleif", "Goldman Sachs Bank USA Inc"),
        ],
    ),
    (
        "Discover Bank",
        "DE",
        "GREENWOOD",
        [
            ("gleif", "DISCOVER BANK"),
            ("cfpb", "Discover Bank Inc."),
            ("gleif", "The Discover Bank"),
        ],
    ),
    (
        "Ally Bank",
        "UT",
        "SANDY",
        [("gleif", "ALLY BANK"), ("cfpb", "Ally Bank, Inc."), ("gleif", "Ally Bank Corp")],
    ),
    (
        "Synchrony Bank",
        "UT",
        "DRAPER",
        [("gleif", "SYNCHRONY BANK"), ("cfpb", "SYNCHRONY BANK INC"), ("gleif", "Synchrony Bank.")],
    ),
    (
        "Citizens Bank, National Association",
        "RI",
        "PROVIDENCE",
        [
            ("gleif", "CITIZENS BANK, N.A."),
            ("cfpb", "CITIZENS BANK NA"),
            ("gleif", "Citizens Bank National Association"),
        ],
    ),
    (
        "Fifth Third Bank, National Association",
        "OH",
        "CINCINNATI",
        [
            ("gleif", "FIFTH THIRD BANK, N.A."),
            ("cfpb", "FIFTH THIRD BANK NATIONAL ASSOCIATION"),
            ("gleif", "Fifth Third Bank NA"),
        ],
    ),
    (
        "KeyBank National Association",
        "OH",
        "CLEVELAND",
        [
            ("gleif", "KEYBANK NATIONAL ASSOCIATION"),
            ("cfpb", "KEYBANK NA"),
            ("gleif", "KeyBank N.A."),
        ],
    ),
    (
        "Regions Bank",
        "AL",
        "BIRMINGHAM",
        [
            ("gleif", "REGIONS BANK"),
            ("cfpb", "Regions Bank, Inc."),
            ("gleif", "Regions Bank Corp."),
        ],
    ),
    (
        "Huntington National Bank",
        "OH",
        "COLUMBUS",
        [
            ("gleif", "THE HUNTINGTON NATIONAL BANK"),
            ("cfpb", "HUNTINGTON NATIONAL BANK"),
            ("gleif", "Huntington National Bank, The"),
        ],
    ),
    (
        "Navy Federal Credit Union",
        "VA",
        "VIENNA",
        [
            ("gleif", "NAVY FEDERAL CREDIT UNION"),
            ("cfpb", "Navy Federal Credit Union."),
            ("gleif", "Navy Federal Credit Union Inc"),
        ],
    ),
    (
        "Santander Bank, N.A.",
        "DE",
        "WILMINGTON",
        [
            ("gleif", "SANTANDER BANK, NATIONAL ASSOCIATION"),
            ("cfpb", "SANTANDER BANK NA"),
            ("gleif", "Santander Bank N.A."),
        ],
    ),
]

# One-letter typos of a legal name (CFPB free text): still the same institution.
TYPOS = [
    ("Wells Fargo Bank, National Association", "WELLS FARGO BNAK NA", "SD", "SIOUX FALLS"),
    ("JPMorgan Chase Bank, National Association", "JP MORGAN CHASE BANK NA", "OH", "COLUMBUS"),
    ("Bank of America, National Association", "BANK OF AMERCIA NA", "NC", "CHARLOTTE"),
    ("Citibank, N.A.", "CITIBANK N A", "SD", "SIOUX FALLS"),
    ("Synchrony Bank", "SYNCHRONEY BANK", "UT", "DRAPER"),
    ("Discover Bank", "DISCOVER BANKK", "DE", "GREENWOOD"),
    ("Navy Federal Credit Union", "NAVY FEDERAL CREDIT UNOIN", "VA", "VIENNA"),
    ("KeyBank National Association", "KEY BANK NATIONAL ASSOCIATION", "OH", "CLEVELAND"),
    ("Regions Bank", "REGION BANK", "AL", "BIRMINGHAM"),
    ("Santander Bank, N.A.", "SANTANDAR BANK NA", "DE", "WILMINGTON"),
]

# Dubai: developers (dld_developer) and broker offices (dld_office) vs GLEIF/DLD variants.
AE_PARTIES: list[tuple[str, str, list[tuple[str, str]]]] = [
    (
        "dld_developer",
        "EMAAR PROPERTIES PJSC",
        [("gleif", "Emaar Properties P.J.S.C."), ("dld_office", "Emaar Properties")],
    ),
    (
        "dld_developer",
        "DAMAC PROPERTIES CO. LLC",
        [("gleif", "DAMAC Properties Co LLC"), ("dld_office", "Damac Properties")],
    ),
    ("dld_developer", "NAKHEEL PJSC", [("gleif", "Nakheel P.J.S.C"), ("dld_office", "NAKHEEL")]),
    ("dld_developer", "SOBHA LLC", [("gleif", "Sobha L.L.C."), ("dld_office", "Sobha")]),
    (
        "dld_developer",
        "AZIZI DEVELOPMENTS LLC",
        [("gleif", "Azizi Developments L.L.C"), ("dld_office", "AZIZI DEVELOPMENTS")],
    ),
    (
        "dld_developer",
        "DUBAI PROPERTIES GROUP LLC",
        [("gleif", "Dubai Properties Group L.L.C."), ("dld_office", "Dubai Properties Group")],
    ),
    (
        "dld_developer",
        "MERAAS DEVELOPMENT LLC",
        [("gleif", "Meraas Development L.L.C."), ("dld_office", "MERAAS DEVELOPMENT")],
    ),
    (
        "dld_developer",
        "ELLINGTON PROPERTIES DEVELOPMENT LLC",
        [
            ("gleif", "Ellington Properties Development L.L.C"),
            ("dld_office", "Ellington Properties Development"),
        ],
    ),
    (
        "dld_office",
        "BETTERHOMES LLC",
        [("gleif", "Betterhomes L.L.C."), ("dld_developer", "BETTERHOMES")],
    ),
    (
        "dld_office",
        "ALLSOPP & ALLSOPP REAL ESTATE BROKERS LLC",
        [
            ("gleif", "Allsopp and Allsopp Real Estate Brokers L.L.C."),
            ("dld_developer", "ALLSOPP AND ALLSOPP REAL ESTATE BROKERS"),
        ],
    ),
    (
        "dld_office",
        "FAM PROPERTIES LLC",
        [("gleif", "FAM Properties L.L.C"), ("dld_developer", "Fam Properties")],
    ),
    (
        "dld_office",
        "DRIVEN PROPERTIES LLC",
        [("gleif", "Driven Properties L.L.C."), ("dld_developer", "DRIVEN PROPERTIES")],
    ),
    (
        "dld_office",
        "HAUS & HAUS REAL ESTATE LLC",
        [
            ("gleif", "Haus and Haus Real Estate L.L.C."),
            ("dld_developer", "HAUS AND HAUS REAL ESTATE"),
        ],
    ),
    (
        "dld_office",
        "PROVIDENT REAL ESTATE LLC",
        [("gleif", "Provident Real Estate L.L.C"), ("dld_developer", "Provident Real Estate")],
    ),
    (
        "dld_office",
        "ESPACE REAL ESTATE LLC",
        [("gleif", "Espace Real Estate L.L.C."), ("dld_developer", "ESPACE REAL ESTATE")],
    ),
]

# Different institutions that share a first token (they block together).
US_NEGATIVES: list[tuple[Side, Side]] = [
    (
        ("First National Bank of Omaha", "US", "NE", "OMAHA"),
        ("First National Bank of Pennsylvania", "US", "PA", "HERMITAGE"),
    ),
    (
        ("First National Bank of Omaha", "US", "NE", "OMAHA"),
        ("First National Bank Texas", "US", "TX", "KILLEEN"),
    ),
    (
        ("First National Bank of Pennsylvania", "US", "PA", "HERMITAGE"),
        ("First National Bank Alaska", "US", "AK", "ANCHORAGE"),
    ),
    (
        ("First Citizens Bank & Trust Company", "US", "NC", "RALEIGH"),
        ("First Citizens National Bank", "US", "TN", "DYERSBURG"),
    ),
    (
        ("First Horizon Bank", "US", "TN", "MEMPHIS"),
        ("First Hawaiian Bank", "US", "HI", "HONOLULU"),
    ),
    (
        ("First Republic Bank", "US", "CA", "SAN FRANCISCO"),
        ("First Interstate Bank", "US", "MT", "BILLINGS"),
    ),
    (("First Bank", "US", "NC", "SOUTHERN PINES"), ("First Merchants Bank", "US", "IN", "MUNCIE")),
    (
        ("Citizens Bank, N.A.", "US", "RI", "PROVIDENCE"),
        ("Citizens Business Bank", "US", "CA", "ONTARIO"),
    ),
    (
        ("Citizens Bank, N.A.", "US", "RI", "PROVIDENCE"),
        ("Citizens First Bank", "US", "FL", "THE VILLAGES"),
    ),
    (
        ("Bank of America, N.A.", "US", "NC", "CHARLOTTE"),
        ("Bank of Hawaii", "US", "HI", "HONOLULU"),
    ),
    (
        ("Bank of America, N.A.", "US", "NC", "CHARLOTTE"),
        ("Bank of the West", "US", "CA", "SAN FRANCISCO"),
    ),
    (
        ("Bank of the West", "US", "CA", "SAN FRANCISCO"),
        ("Bank of the Ozarks", "US", "AR", "LITTLE ROCK"),
    ),
    (("Bank OZK", "US", "AR", "LITTLE ROCK"), ("Bank of Oklahoma", "US", "OK", "TULSA")),
    (("Capital One, N.A.", "US", "VA", "MC LEAN"), ("Capital Bank, N.A.", "US", "MD", "ROCKVILLE")),
    (
        ("Capital One, N.A.", "US", "VA", "MC LEAN"),
        ("Capitol Federal Savings Bank", "US", "KS", "TOPEKA"),
    ),
    (
        ("Wells Fargo Bank, N.A.", "US", "SD", "SIOUX FALLS"),
        ("Wells Bank", "US", "IA", "PLATTE CITY"),
    ),
    (
        ("Huntington National Bank", "US", "OH", "COLUMBUS"),
        ("Huntingdon Valley Bank", "US", "PA", "DOYLESTOWN"),
    ),
    (("TD Bank, N.A.", "US", "DE", "WILMINGTON"), ("TBK Bank, SSB", "US", "TX", "DALLAS")),
    (("PNC Bank, N.A.", "US", "DE", "WILMINGTON"), ("PlainsCapital Bank", "US", "TX", "DALLAS")),
    (("Regions Bank", "US", "AL", "BIRMINGHAM"), ("Republic Bank", "US", "KY", "LOUISVILLE")),
    (("Ally Bank", "US", "UT", "SANDY"), ("Alliance Bank", "US", "MN", "CAPE GIRARDEAU")),
    (
        ("Discover Bank", "US", "DE", "GREENWOOD"),
        ("Discovery Federal Credit Union", "US", "PA", "WYOMISSING"),
    ),
    (("Synchrony Bank", "US", "UT", "DRAPER"), ("Symphony Bank", "US", "OH", "DAYTON")),
    (
        ("Goldman Sachs Bank USA", "US", "NY", "NEW YORK"),
        ("Golden Bank, N.A.", "US", "TX", "HOUSTON"),
    ),
    (
        ("Navy Federal Credit Union", "US", "VA", "VIENNA"),
        ("Navy Army Community Credit Union", "US", "TX", "CORPUS CHRISTI"),
    ),
    (
        ("Fifth Third Bank, N.A.", "US", "OH", "CINCINNATI"),
        ("Fifth District Savings Bank", "US", "LA", "NEW ORLEANS"),
    ),
    (
        ("KeyBank N.A.", "US", "OH", "CLEVELAND"),
        ("Key Community Bank", "US", "MN", "INVER GROVE HEIGHTS"),
    ),
    (("U.S. Bank N.A.", "US", "OH", "CINCINNATI"), ("US Century Bank", "US", "FL", "MIAMI")),
    (
        ("Santander Bank, N.A.", "US", "DE", "WILMINGTON"),
        ("Santa Cruz County Bank", "US", "CA", "SANTA CRUZ"),
    ),
    (("Truist Bank", "US", "NC", "CHARLOTTE"), ("Trustmark National Bank", "US", "MS", "JACKSON")),
    (
        ("JPMorgan Chase Bank, N.A.", "US", "OH", "COLUMBUS"),
        ("Chase Bank of Texas", "US", "TX", "HOUSTON"),
    ),
    (
        ("Citibank, N.A.", "US", "SD", "SIOUX FALLS"),
        ("City National Bank", "US", "CA", "LOS ANGELES"),
    ),
    (
        ("American Express National Bank", "US", "UT", "SANDY"),
        ("American National Bank", "US", "NE", "OMAHA"),
    ),
    (
        ("American Express National Bank", "US", "UT", "SANDY"),
        ("American Bank, N.A.", "US", "TX", "CORPUS CHRISTI"),
    ),
    (("Comerica Bank", "US", "TX", "DALLAS"), ("Commerce Bank", "US", "MO", "KANSAS CITY")),
    (("Frost Bank", "US", "TX", "SAN ANTONIO"), ("Frontier Bank", "US", "NE", "LINCOLN")),
    (
        ("Zions Bancorporation, N.A.", "US", "UT", "SALT LAKE CITY"),
        ("Zion National Bank", "US", "UT", "SPRINGDALE"),
    ),
    (
        ("Associated Bank, N.A.", "US", "WI", "GREEN BAY"),
        ("Associated Credit Union", "US", "GA", "NORCROSS"),
    ),
    (
        ("Webster Bank, N.A.", "US", "CT", "WATERBURY"),
        ("Webster City Federal Bank", "US", "IA", "WEBSTER CITY"),
    ),
    (
        ("Valley National Bank", "US", "NJ", "WAYNE"),
        ("Valley Bank of Nevada", "US", "NV", "LAS VEGAS"),
    ),
    (
        ("BMO Bank N.A.", "US", "IL", "CHICAGO"),
        ("BMW Bank of North America", "US", "UT", "SALT LAKE CITY"),
    ),
    (
        ("Charles Schwab Bank, SSB", "US", "TX", "WESTLAKE"),
        ("Charles River Bank", "US", "MA", "MEDWAY"),
    ),
    (
        ("Morgan Stanley Bank, N.A.", "US", "UT", "SALT LAKE CITY"),
        ("Morgan Bank", "US", "OR", "PORTLAND"),
    ),
    (
        ("State Street Bank and Trust Company", "US", "MA", "BOSTON"),
        ("State Bank of India", "US", "NY", "NEW YORK"),
    ),
    (
        ("Northern Trust Company", "US", "IL", "CHICAGO"),
        ("Northern Bank & Trust Company", "US", "MA", "WOBURN"),
    ),
    (("Flagstar Bank, N.A.", "US", "NY", "HICKSVILLE"), ("Flag Bank", "US", "GA", "ATLANTA")),
    (("Western Alliance Bank", "US", "AZ", "PHOENIX"), ("Western Bank", "US", "NM", "LORDSBURG")),
    (("East West Bank", "US", "CA", "PASADENA"), ("Eastern Bank", "US", "MA", "BOSTON")),
    (("Cullen/Frost Bankers", "US", "TX", "SAN ANTONIO"), ("Cullman Bank", "US", "AL", "CULLMAN")),
]

# Names whose location is unknown on one side (CFPB has no city): the name alone decides.
US_NEGATIVES_NO_LOCATION: list[tuple[Side, Side]] = [
    (
        ("FIRST NATIONAL BANK OF OMAHA", "US", None, None),
        ("First National Bank of Pennsylvania", "US", "PA", "HERMITAGE"),
    ),
    (("BANK OF HAWAII", "US", None, None), ("Bank of America, N.A.", "US", "NC", "CHARLOTTE")),
    (("CAPITAL BANK NA", "US", None, None), ("Capital One, N.A.", "US", "VA", "MC LEAN")),
    (
        ("CITIZENS BUSINESS BANK", "US", None, None),
        ("Citizens Bank, N.A.", "US", "RI", "PROVIDENCE"),
    ),
    (("FIRST HAWAIIAN BANK", "US", None, None), ("First Horizon Bank", "US", "TN", "MEMPHIS")),
    (
        ("AMERICAN NATIONAL BANK", "US", None, None),
        ("American Express National Bank", "US", "UT", "SANDY"),
    ),
    (("COMMERCE BANK", "US", None, None), ("Comerica Bank", "US", "TX", "DALLAS")),
    (("FRONTIER BANK", "US", None, None), ("Frost Bank", "US", "TX", "SAN ANTONIO")),
    (("CITY NATIONAL BANK", "US", None, None), ("Citibank, N.A.", "US", "SD", "SIOUX FALLS")),
    (("WELLS BANK", "US", None, None), ("Wells Fargo Bank, N.A.", "US", "SD", "SIOUX FALLS")),
]

AE_NEGATIVES: list[tuple[str, str, str, str]] = [
    # source A, name A, source B, name B
    ("dld_office", "EMIRATES NBD PROPERTIES LLC", "gleif", "Emirates Islamic Bank PJSC"),
    ("dld_developer", "EMAAR PROPERTIES PJSC", "dld_developer", "EMAAR DEVELOPMENT PJSC"),
    ("dld_developer", "DAMAC PROPERTIES CO. LLC", "dld_office", "DAMAC MAISON REAL ESTATE LLC"),
    ("dld_developer", "DUBAI PROPERTIES GROUP LLC", "dld_developer", "DUBAI HOLDING LLC"),
    ("dld_developer", "DUBAI PROPERTIES GROUP LLC", "gleif", "Dubai Investments PJSC"),
    ("dld_developer", "AZIZI DEVELOPMENTS LLC", "dld_office", "AZIZ REAL ESTATE BROKERS LLC"),
    ("dld_developer", "SOBHA LLC", "dld_developer", "SOBHA REALTY HOLDINGS LTD"),
    ("dld_developer", "NAKHEEL PJSC", "dld_office", "NAKHLA REAL ESTATE LLC"),
    ("dld_developer", "MERAAS DEVELOPMENT LLC", "dld_developer", "MERAAS HOLDING LLC"),
    ("dld_office", "BETTERHOMES LLC", "dld_office", "BETTER LIVING REAL ESTATE LLC"),
    ("dld_office", "FAM PROPERTIES LLC", "dld_office", "FAMILY HOMES REAL ESTATE LLC"),
    ("dld_office", "DRIVEN PROPERTIES LLC", "dld_office", "DRIVEN FORBES GLOBAL PROPERTIES LLC"),
    ("dld_office", "HAUS & HAUS REAL ESTATE LLC", "dld_office", "HAUSER REAL ESTATE LLC"),
    ("dld_office", "PROVIDENT REAL ESTATE LLC", "dld_office", "PROVIDENCE REAL ESTATE LLC"),
    ("dld_office", "ESPACE REAL ESTATE LLC", "dld_office", "SPACE REAL ESTATE LLC"),
    (
        "dld_office",
        "ALLSOPP & ALLSOPP REAL ESTATE BROKERS LLC",
        "dld_office",
        "ALL STAR REAL ESTATE BROKERS LLC",
    ),
    (
        "dld_developer",
        "ELLINGTON PROPERTIES DEVELOPMENT LLC",
        "dld_developer",
        "ELLINGTON HOLDINGS LTD",
    ),
    ("gleif", "Emirates NBD Bank (P.J.S.C)", "gleif", "Emirates Islamic Bank PJSC"),
    ("gleif", "Emirates NBD Bank (P.J.S.C)", "gleif", "Emirates Investment Bank PJSC"),
    ("gleif", "Dubai Islamic Bank PJSC", "gleif", "Dubai Commercial Bank PSC"),
    ("gleif", "Abu Dhabi Commercial Bank PJSC", "gleif", "Abu Dhabi Islamic Bank PJSC"),
    ("gleif", "Mashreqbank PSC", "gleif", "Mashreq Al Islami Finance Company PJSC"),
    ("gleif", "First Abu Dhabi Bank PJSC", "gleif", "Abu Dhabi First Holdings LLC"),
    ("gleif", "Commercial Bank of Dubai PSC", "gleif", "Commercial Bank International PSC"),
    ("dld_developer", "SELECT GROUP LLC", "dld_developer", "SELECT PROPERTY LLC"),
    ("dld_developer", "OMNIYAT PROPERTIES LLC", "dld_developer", "OMNI PROPERTIES LLC"),
    ("dld_developer", "DANUBE PROPERTIES LLC", "dld_developer", "DANUBE BUILDING MATERIALS FZCO"),
    ("dld_developer", "BINGHATTI DEVELOPERS FZE", "dld_developer", "BINGHATTI HOLDING LTD"),
    ("dld_developer", "DEYAAR DEVELOPMENT PJSC", "dld_developer", "DEYAR REAL ESTATE LLC"),
    ("dld_developer", "UNION PROPERTIES PJSC", "dld_developer", "UNITED PROPERTIES LLC"),
]

UNRELATED: list[tuple[Side, Side]] = [
    (
        ("Wells Fargo Bank, N.A.", "US", "SD", "SIOUX FALLS"),
        ("JPMorgan Chase Bank, N.A.", "US", "OH", "COLUMBUS"),
    ),
    (("Citibank, N.A.", "US", "SD", "SIOUX FALLS"), ("Discover Bank", "US", "DE", "GREENWOOD")),
    (("Ally Bank", "US", "UT", "SANDY"), ("Synchrony Bank", "US", "UT", "DRAPER")),
    (("Truist Bank", "US", "NC", "CHARLOTTE"), ("Bank of America, N.A.", "US", "NC", "CHARLOTTE")),
    (("PNC Bank, N.A.", "US", "DE", "WILMINGTON"), ("TD Bank, N.A.", "US", "DE", "WILMINGTON")),
    (
        ("Regions Bank", "US", "AL", "BIRMINGHAM"),
        ("Fifth Third Bank, N.A.", "US", "OH", "CINCINNATI"),
    ),
    (
        ("Goldman Sachs Bank USA", "US", "NY", "NEW YORK"),
        ("Capital One, N.A.", "US", "VA", "MC LEAN"),
    ),
    (
        ("KeyBank N.A.", "US", "OH", "CLEVELAND"),
        ("Huntington National Bank", "US", "OH", "COLUMBUS"),
    ),
    (
        ("Santander Bank, N.A.", "US", "DE", "WILMINGTON"),
        ("Citizens Bank, N.A.", "US", "RI", "PROVIDENCE"),
    ),
    (
        ("Navy Federal Credit Union", "US", "VA", "VIENNA"),
        ("U.S. Bank N.A.", "US", "OH", "CINCINNATI"),
    ),
]

AE_LOC = ("AE", "DUBAI", "DUBAI")

FIELDS = [
    "pair_no",
    "left_source",
    "left_key",
    "left_name",
    "left_country",
    "left_region",
    "left_city",
    "right_source",
    "right_key",
    "right_name",
    "right_country",
    "right_region",
    "right_city",
    "label",
    "kind",
]


def build() -> list[dict[str, object]]:
    rows: list[dict[str, object]] = []

    def add(left: tuple[str, Side], right: tuple[str, Side], label: str, kind: str) -> None:
        n = len(rows) + 1
        (ls, (ln, lc, lr, lcity)), (rs, (rn, rc, rr, rcity)) = left, right
        rows.append(
            {
                "pair_no": n,
                "left_source": ls,
                "left_key": f"L{n:03d}",
                "left_name": ln,
                "left_country": lc,
                "left_region": lr or "",
                "left_city": lcity or "",
                "right_source": rs,
                "right_key": f"R{n:03d}",
                "right_name": rn,
                "right_country": rc,
                "right_region": rr or "",
                "right_city": rcity or "",
                "label": label,
                "kind": kind,
            }
        )

    # Matches: FDIC legal name against every other source's spelling (located both sides,
    # except CFPB, which has no city).
    for legal, region, city, variants in US_BANKS:
        for source, variant in variants:
            loc = (None, None) if source == "cfpb" else (region, city)
            add(
                ("fdic", (legal, "US", region, city)),
                (source, (variant, "US", *loc)),
                "match",
                "variant",
            )
    for legal, typo, region, city in TYPOS:
        add(
            ("fdic", (legal, "US", region, city)),
            ("cfpb", (typo, "US", None, None)),
            "match",
            "typo",
        )
    for source, name, variants in AE_PARTIES:
        for vsource, variant in variants:
            add((source, (name, *AE_LOC)), (vsource, (variant, *AE_LOC)), "match", "variant")

    # Non-matches.
    for a, b in US_NEGATIVES:
        add(("fdic", a), ("gleif", b), "no_match", "shared_first_token")
    for a, b in US_NEGATIVES_NO_LOCATION:
        add(("cfpb", a), ("fdic", b), "no_match", "shared_first_token_no_location")
    for sa, na, sb, nb in AE_NEGATIVES:
        add((sa, (na, *AE_LOC)), (sb, (nb, *AE_LOC)), "no_match", "shared_first_token")
    for a, b in UNRELATED:
        add(("fdic", a), ("gleif", b), "no_match", "unrelated")
    return rows


def main() -> None:
    rows = build()
    if len(rows) != 200:
        raise SystemExit(f"expected 200 pairs, built {len(rows)}")
    with OUT.open("w", encoding="utf-8", newline="") as fh:
        fh.write(
            "# Synthetic labelled pairs for the P5 precision/recall regression (E1-PR-34).\n"
            "# Labels are true by construction over fixture names, not reviewed production\n"
            "# data. Built by build_labelled_pairs.py; edit that file, not this one.\n"
        )
        writer = csv.DictWriter(fh, fieldnames=FIELDS, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


if __name__ == "__main__":
    main()
