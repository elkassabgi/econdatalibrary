"""Declared date rules: how a source's loader turns a period into ``obs_date``.

A source is listed here only when the period parser of its loader was read in this repository. The rule says
where in the period the label sits; it does NOT say one frequency for the source (one source holds many).
A source that is not listed has no declared rule: :mod:`econdl._timestd` then reads the dates of each series
and marks the answer ``time_basis = "dates"``.

Families
--------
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
    # jobs/ingest_ilostat.py, fetchers/_uis.py, fetchers/imf_commodity.py, fetchers/_faostat.py and _imf_mapped.py
    # (the sources whose map file says "date_convention": "start")
    START: """
        ilostat unesco_natmon unesco_sdg imf_commodity imf_fiscaldecentralization imf_hpdd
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

# Tables whose STORED date is known to be wrong. Such a date never becomes a period, also not under a rule of the
# caller. "all" = every row of the table; "07-31" = the rows dated 31 July (the other rows have real dates).
#   cbs_nl    compared with the publisher's own period titles for all its tables on 2026-12-23. A period code that
#             holds no date (X0...) is stored as 31 July, or the year of a group (start, marriage, build) is
#             stored as the date. 31 July is RIGHT in the school-year tables, which are not in this list.
#   hagstofa and scb: tools/flowgrain_known_store_defects.txt. The hagstofa tables that start in 1900 while the title
#             names an earlier year are NOT here: years are missing there, which does not make a stored date wrong.
WRONG_DATES: dict[str, dict[str, str]] = {
    "cbs_nl": {
        **dict.fromkeys("""
            03722GLD 37129 37169ewl 37282 37436 37450 60046eng 60046ned 60047ned 70772ned 70844ned 71020ned
            71038ned 71040ned 71041ned 71051ned 71244NED 71421ned 71489ned 71772ned 71775ned 71885ned 80004ned
            80066eng 80066ned 80190ned 80339ned 80352ned 80396ned 80447eng 80447ned 81010eng 81010ned 81976NED
            82810NED 82811NED 82926NED 82927NED 82928NED 83002NED 83216NED 83217NED 83218NED 83282NED 83285NED
            83286NED 83305NED 84140NED 84317NED 84318NED 84319NED 85011NED 85071NED 85534NED
        """.split(), "all"),
        **dict.fromkeys("""
            37117 37137emi 37448 37456 37456eng 37488 37488eng 60009 60010 60020 70045 70087ned 70140eng 70140ned
            70254NED 70699eng 70699ned 70703ned 70742ned 70840ned 70895ENG 70895ned 7110_96 71291ned 71292ned
            71293ned 71294ned 71300ned 71303ned 71304ned 71309ned 71311eng 71311ned 71313eng 71313ned 71469ned
            71470ned 71540ned 71813ned 71882eng 71882ned 71988ned 7219WEER 7258BAAN 7313MTSR 7331 80068ned 80182ned
            80370eng 80453ned 81135eng 81135ned 81431ENG 81431ned 81432ENG 81432ned 81433ENG 81433ned 81434ENG
            81434ned 81462ENG 81462ned 81463ENG 81463ned 81464ENG 81464ned 81565NED 81574NED 83075NED 83136NED
            CDIENST1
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

DECLARED: dict[str, str] ={s: fam for fam, names in _FAMILIES.items() for s in names.split()}
