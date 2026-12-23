"""Reviewed rules: how a source stores a period as ``obs_date``, and where it states the frequency.

A period is ``declared`` only when BOTH facts are known for the series:

1. where in the period ``obs_date`` sits (``DECLARED``), and
2. the frequency, stated by the publisher in the key (``KEY_FREQUENCY``, ``ID_FREQUENCY``) or true for the whole
   data set (``SOURCE_FREQUENCY``).

A source for which only the first fact is known (oecd, insee_bdm, bls) gives ``inferred`` periods, because the
frequency is then read from the gaps between the dates.

Families (the first fact)
-------------------------
``year_end_sub_start``   a year is stored as 31 December; a half-year, quarter, month or ISO week as its first day.
``start``                every period is stored as its first day.
``end``                  every period is stored as its last day (an ISO week as its Sunday).
``shared_year_end``      as ``year_end_sub_start``, but 31 December is ALSO the label of a school or split year
                         ("2003-2004" -> 2003-12-31). The label cannot tell the two apart, so an annual span
                         is not given without a rule from the user.
"""
from __future__ import annotations

YEAR_END_SUB_START = "year_end_sub_start"
START = "start"
END = "end"
SHARED_YEAR_END = "shared_year_end"

_FAMILIES = {
    # updater/strategies/fetchers/{eurostat,ecb,oecd,insee_bdm}.py, jobs/ingest_bis_full.py,
    # jobs/_sdmx_common.py (istat), jobs/ingest_bls.py, jobs/ingest_unctad_ds.py (parse_time)
    YEAR_END_SUB_START: """
        eurostat ecb oecd insee_bdm bis istat bls
        unctad_biotrademerch unctad_commoditypricea unctad_commoditypriceindicesa unctad_commoditypriceindicesm
        unctad_commoditypricem unctad_concentdiversindices unctad_contportthroughput unctad_cpi_annual
        unctad_curraccbalance unctad_exchangeratecrosstab unctad_fdiflowsstock unctad_gdpcomponent unctad_gdptotal
        unctad_gni unctad_lsci unctad_lscim unctad_merchantfleet unctad_merchvolumequarterly unctad_pci unctad_plsci
        unctad_popdependency unctad_poptotal unctad_portcalls unctad_portcallss unctad_remittances
        unctad_seabornetrade unctad_termsoftrade unctad_totandcomservicesquarterly unctad_trademerchbalance
        unctad_trademerchtotal unctad_tradepriceindicesq unctad_ucpia unctad_ucpim
    """,
    # jobs/ingest_ilostat.py, fetchers/_uis.py, fetchers/imf_commodity.py, fetchers/_faostat.py (the sources whose
    # map file says "date_convention": "start")
    START: """
        ilostat unesco_natmon unesco_sdg imf_commodity
        fao_ep fao_et fao_fo fao_ga fao_gb fao_ge fao_gf fao_gn fao_gr fao_gt fao_gy fao_ic fao_oa fao_pp fao_qa
        fao_qcl fao_ql fao_qp fao_rp
    """,
    # jobs/ingest_abs_full.py; jobs/ingest_imf_direct.py through the fetchers/imf_*_direct.py files
    END: """
        abs
        imf_afrreo_direct imf_apdreo_direct imf_bop_direct imf_bopagg_direct imf_cofer_direct imf_cpi_direct
        imf_ctot_direct imf_dip_direct imf_eer_direct imf_er_direct imf_fas_direct imf_fd_direct imf_fdi_direct
        imf_fm_direct imf_fsibsis_direct imf_fsic_direct imf_fsicdm_direct imf_gfsbs_direct imf_gfscofog_direct
        imf_gfssfcp_direct imf_gfssoef_direct imf_gfssoo_direct imf_gfsssuc_direct imf_gsatf_direct imf_gslepm_direct
        imf_gslgrghts_direct imf_gsli_direct imf_gssdo_direct imf_hpd_direct imf_icsd_direct imf_imts_direct
        imf_irfcl_direct imf_ls_direct imf_mcdreo_direct imf_mfsdc_direct imf_mfsfmp_direct imf_mfsir_direct
        imf_mfsma_direct imf_mfsofc_direct imf_namain_direct imf_pi_direct imf_pip_direct imf_piwca_direct
        imf_psbs_direct imf_qgfs_direct imf_sdg_direct imf_whdreo_direct imf_world_direct
    """,
    # core/pxweb.py parse_period; fetchers/cso.py; jobs/ingest_ons_uk.py (financial years, two-year intervals)
    SHARED_YEAR_END: """
        bfs dst hagstofa scb ssb statfin stat_estonia stat_latvia stat_slovenia cso ons_uk
    """,
}
DECLARED: dict[str, str] = {s: fam for fam, names in _FAMILIES.items() for s in names.split()}

# Where the KEY of a row states the frequency code (A, S, H, Q, M, W, D, B). "freq" = the dimension of that name
# (freq=A). A number = the place among the parts of the key, cut at ":" and "." after the source name, from 0; -1 is
# the last part. The layouts are the loaders' and the resolvers' (_resolve.py). For the imf_*_direct sources the
# place was compared with the frequency word in the titles of up to 200 catalogue entries for each source: all agree.
KEY_FREQUENCY: dict[str, object] = {
    "eurostat": "freq", "istat": "freq", "bis": 0, "ecb": 1, "imf_commodity": 1, "abs": -1,
    **{s: 2 for s in DECLARED if s.startswith("imf_") and s.endswith("_direct")},
    "imf_bop_direct": 3, "imf_cpi_direct": 3, "imf_gsatf_direct": 3, "imf_gslepm_direct": 3, "imf_gssdo_direct": 4,
    "imf_sdg_direct": 7, "imf_namain_direct": 10,
    # catalogued by table: the row holds more parts than the catalogue id
    "imf_imts_direct": 3, "imf_qgfs_direct": 3, "imf_dip_direct": 4, "imf_gsli_direct": 4, "imf_pip_direct": 5,
}
# The rows of ilostat do not state it, but the id of the indicator does: CPI_NCYR_COI_RT_M.
ID_FREQUENCY = frozenset(["ilostat"])

# The whole data set has one frequency: the name of the UNCTAD report says it, and the loaders of fao_* and unesco_*
# read a year and nothing else.
SOURCE_FREQUENCY: dict[str, str] = {
    **{s: "annual" for s in DECLARED if s.startswith(("unctad_", "fao_", "unesco_"))},
    **dict.fromkeys("unctad_lsci unctad_plsci unctad_merchvolumequarterly unctad_totandcomservicesquarterly "
                    "unctad_tradepriceindicesq".split(), "quarterly"),
    **dict.fromkeys("unctad_lscim unctad_commoditypricem unctad_commoditypriceindicesm unctad_ucpim".split(),
                    "monthly"),
    "unctad_portcallss": "half-yearly",
}

# The publisher's year can be a financial year (July to June), and the label does not say which.
FINANCIAL_YEARS = frozenset(["abs"])

# Tables whose STORED date is known to be wrong. Such a date never becomes a period, also not under a rule of the
# caller. "all" = every row of the table; "07-31" = the rows dated 31 July (the other rows have real dates).
#   cbs_nl    compared with the publisher's own period titles for all its tables. A period code that holds no date
#             (X0...) is stored as 31 July; or the year of a group (start, marriage, build) is stored as the date;
#             or a part of a year or a span of years is stored as one year. 31 July is RIGHT in the school-year
#             tables, which are not in this list.
#   hagstofa and scb: tools/flowgrain_known_store_defects.txt. The hagstofa tables that start in 1900 while the title
#             names an earlier year are NOT here: years are missing there, which does not make a stored date wrong.
# The list is as old as this date. The reason text shows it, because a table can be repaired or found later.
WRONG_DATES_AS_OF = "2026-12-23"
WRONG_DATES: dict[str, dict[str, str]] = {
    "cbs_nl": {
        **dict.fromkeys("""
            03722GLD 07223ENG 37129 37169ewl 37237 37282 37333 37436 37450 37763 60046eng 60046ned 60047ned 70017
            70017eng 70772ned 70844ned 71020ned 71038ned 71040ned 71041ned 71051ned 71206ned 71244NED 71421ned
            71489ned 71772ned 71775ned 71885ned 80004ned 80006eng 80029ned 80066eng 80066ned 80190ned 80232ned
            80339ned 80352ned 80396ned 80447eng 80447ned 81010eng 81010ned 81260ned 81261ned 81262ned 81263ned
            81298ned 81482ned 81560NED 81569NED 81571NED 81574NED 81976NED 82306NED 82307NED 82810NED 82811NED
            82926NED 82927NED 82928NED 82967NED 82968NED 82969NED 83002NED 83028NED 83216NED 83217NED 83218NED
            83282NED 83285NED 83286NED 83305NED 83926ENG 83926NED 84137NED 84140NED 84317NED 84318NED 84319NED
            84553NED 84754NED 85005NED 85011NED 85071NED 85094NED 85095NED 85102NED 85427ENG 85427NED 85428ENG
            85428NED 85429ENG 85429NED 85430NED 85431NED 85432NED 85433NED 85519NED 85534NED 85566NED 85680ENG
            85680NED 85681ENG 85681NED 85682ENG 85682NED 85683ENG 85683NED
        """.split(), "all"),
        **dict.fromkeys("""
            37117 37137emi 37448 37456 37456eng 37488 37488eng 60009 60010 60020 70045 70087ned 70140eng 70140ned
            70254NED 70699eng 70699ned 70703ned 70742ned 70840ned 70895ENG 70895ned 7110_96 71291ned 71292ned
            71293ned 71294ned 71300ned 71303ned 71304ned 71309ned 71311eng 71311ned 71313eng 71313ned 71469ned
            71470ned 71540ned 71813ned 71882eng 71882ned 71988ned 7219WEER 7258BAAN 7313MTSR 7331 80068ned 80182ned
            80370eng 80453ned 81135eng 81135ned 81431ENG 81431ned 81432ENG 81432ned 81433ENG 81433ned 81434ENG
            81434ned 81462ENG 81462ned 81463ENG 81463ned 81464ENG 81464ned 81565NED 83075NED 83136NED CDIENST1
        """.split(), "07-31"),
    },
    "hagstofa": {"MAN02007.px": "all"},
    "scb": dict.fromkeys("MotFlyktLanBAS MotFlyktAldBAS MotFlyktUtbBAS Adopterade AdopteradeCKM".split(), "all"),
}

# Names of a time dimension inside a series key ("...:Tid=2022:..."), compared exactly and without case. A part of a
# name is not enough: "LeeftijdBeginPeriode" is an age.
KEY_YEAR = frozenset("tid time aika year ar år ár aar aasta vuosi leto jahr gads gadi gadu année año jaar perioden "
                     "periods tidsperiod tijd".split())
KEY_MONTH = frozenset("month manad månad maaned måned maned manudur mánuður kuukausi kk mesec kuu monat menesis "
                      "menesi mēnesis maand maanden".split())
KEY_QUARTER = frozenset("quarter kvartal kvartaal quartal neljannes neljännes ceturksnis kwartaal ársfjórðungur "
                        "arsfjordungur četrtletje cetrtletje".split())
