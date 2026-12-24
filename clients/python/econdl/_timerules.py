"""Reviewed rules: how a source stores a period as ``obs_date``, and where it states the frequency.

A period is ``declared`` only when BOTH facts are known for the series:

1. where in the period ``obs_date`` sits (``DECLARED``), and
2. the frequency, stated by the publisher in the key (``KEY_FREQUENCY``, ``ID_FREQUENCY``, ``SERIES_FREQUENCY``) or
   true for the whole data set (``SOURCE_FREQUENCY``).

A source for which only the first fact is known (insee_bdm, bls) gives ``inferred`` periods, because the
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
# The catalogue id does not state it, but the publisher's own key does: OECD's key of the first group starts with "Q.",
# and the second part of the others is "M". Matched on the whole id: an id that is not here has no stated frequency.
SERIES_FREQUENCY: dict[str, dict[str, str]] = {
    "oecd": {
        "Q": """
            GDP_GROWTH_QOQ:AUS GDP_GROWTH_QOQ:CAN GDP_GROWTH_QOQ:CHE GDP_GROWTH_QOQ:DEU GDP_GROWTH_QOQ:ESP
            GDP_GROWTH_QOQ:FRA GDP_GROWTH_QOQ:GBR GDP_GROWTH_QOQ:ITA GDP_GROWTH_QOQ:JPN GDP_GROWTH_QOQ:KOR
            GDP_GROWTH_QOQ:MEX GDP_GROWTH_QOQ:NLD GDP_GROWTH_QOQ:OECD GDP_GROWTH_QOQ:SWE GDP_GROWTH_QOQ:USA
            GDP_GROWTH_YOY:AUS GDP_GROWTH_YOY:CAN GDP_GROWTH_YOY:DEU GDP_GROWTH_YOY:ESP GDP_GROWTH_YOY:FRA
            GDP_GROWTH_YOY:GBR GDP_GROWTH_YOY:ITA GDP_GROWTH_YOY:JPN GDP_GROWTH_YOY:KOR GDP_GROWTH_YOY:OECD
            GDP_GROWTH_YOY:USA
        """,
        "M": "CPI_YOY:GBR CPI_YOY:USA",
    },
}
# The rows hold the publisher's key and not that id. * = the last part of the id (_OECD_TEMPLATES in _resolve.py).
SERIES_KEYS: dict[str, dict[str, str]] = {
    "oecd": {
        "GDP_GROWTH_QOQ": "Q.Y.*.S1.S1.B1GQ._Z._Z._Z.PC.L.G1.T0102",
        "GDP_GROWTH_YOY": "Q.Y.*.S1.S1.B1GQ._Z._Z._Z.PC.L.GY.T0102",
        "CPI_YOY": "*.M.N.CPI.PA._T.N.GY",
    },
}

# The whole data set has one frequency: the name of the UNCTAD report says it, and the loaders of fao_* and unesco_*
# read a year and nothing else.
SOURCE_FREQUENCY: dict[str, str] = {
    **{s: "annual" for s in DECLARED if s.startswith(("unctad_", "fao_", "unesco_")) and s not in ("fao_et", "fao_pp")},
    **dict.fromkeys("unctad_lsci unctad_plsci unctad_merchvolumequarterly unctad_totandcomservicesquarterly "
                    "unctad_tradepriceindicesq".split(), "quarterly"),
    **dict.fromkeys("unctad_lscim unctad_commoditypricem unctad_commoditypriceindicesm unctad_ucpim".split(),
                    "monthly"),
    "unctad_portcallss": "half-yearly",
}

# The publisher's year can be another year than January to December, and neither the key nor the label says which.
# An annual period needs a rule from the user. The kind of year stands in the reason: year_can_be_a_<kind>_year.
#   financial   abs (July to June). The IMF: its publications list economies whose data are on a fiscal year, and it
#               files such a year under the calendar year that holds most of its months. National accounts (UNCTAD):
#               the UN questionnaire behind them asks each country for its type of fiscal year.
#   school      UNESCO: the year in which the school year ends. istat: its school and university tables have no mark.
#   farm        FAO: "Livestock numbers have been grouped in 12-month periods ending 30 September", and meat and milk
#               of some countries end in May, June or September. Crops (fao_qp) have the calendar year of the harvest.
OTHER_YEARS: dict[str, str] = {
    **{s: "financial" for s in DECLARED if s.startswith("imf_") and s.endswith("_direct")},
    **dict.fromkeys("abs unctad_gdptotal unctad_gdpcomponent unctad_gni".split(), "financial"),
    **dict.fromkeys("istat unesco_natmon unesco_sdg".split(), "school"),
    **dict.fromkeys("fao_qa fao_qcl fao_ql".split(), "farm"),
}
# The same for single tables, by the name of the table in the catalogue id.
OTHER_YEAR_TABLES: dict[str, dict[str, str]] = {
    "eurostat": {"school": "educ_|^hrst_fl_te|^hlth_rs_grd|^tps00217$|^med_ps2[2-6]$",
                 "farm": "^(enp[es]_)?apro_c|^org_crop|^med_ag2$|^tag00(025|027|047|049|051|053|093|094|103|120)$"},
}
# Monthly rows whose value covers the twelve months that end there: the month is not the period.
TWELVE_MONTH_TABLES: dict[str, str] = {"eurostat": "^prc_hicp_mv12"}
# Yearly rows whose value covers several years: averages and sums of three or five years, long-term averages, and
# shares of persons over two to four years. The titles of the publisher say so. A percentage change against an earlier
# year (tipsex10) is not in the list: its value belongs to its own year. hlth_cd_ypyll is not in it either: Eurostat's
# notes on the causes of death (hlth_cdeath) say that it was "changed from 3-year average to annual data".
SEVERAL_YEAR_TABLES: dict[str, str] = {
    "eurostat": "^hlth_cd_y(cdr[2fmt]|inf[or]|nr[fmt]|perro|perrto|ro|sdr[12])$|^ilc_lvhl36$|^tepsr_wc230$"
                "|^tips(bp|un)10$|^proj_25r(aasfr|alexp|dbal)$|^env_wat_ltaa$|^ten00001$|^ilc_li51$|^ilc_di30[bc]$",
}
# The row does not state the period.
PERIOD_NOT_STATED = frozenset(["fao_et", "fao_pp"])

# Names of a time dimension inside a series key ("...:Tid=2022:..."), compared exactly and without case. A part of a
# name is not enough: "LeeftijdBeginPeriode" is an age.
KEY_YEAR = frozenset("tid time aika year ar år ár aar aasta vuosi leto jahr gads gadi gadu année año jaar perioden "
                     "periods tidsperiod tijd".split())
KEY_MONTH = frozenset("month manad månad maaned måned maned manudur mánuður kuukausi kk mesec kuu monat menesis "
                      "menesi mēnesis maand maanden".split())
KEY_QUARTER = frozenset("quarter kvartal kvartaal quartal neljannes neljännes ceturksnis kwartaal ársfjórðungur "
                        "arsfjordungur četrtletje cetrtletje".split())
