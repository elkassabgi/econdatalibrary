"""StatFin tables that Statistics Finland moved from the database StatFin to its archive StatFin_Passiivi.

We publish these tables under their old address, and the old address is gone. The archive file has the same table
number, folder and title, and it is final. statfin.py reads each file ONCE, compares it with our stored rows, and
writes only when they agree (see _compare_moved there). The public ids do not change.

Written by a person, in a reviewed change. Source: the list of the archive (StatFin_Passiivi?query=*) on 2026-12-23,
where each of these numbers has one file. A table that moves later is named in the log of the pass (it is held, and
no longer listed); it is then added here.
"""
from __future__ import annotations

import datetime as _dt

# {address in StatFin = our id: address in StatFin_Passiivi}
MOVED: dict[str, str] = {
    "ashi/12dd.px": "ashi/statfin_pas_12dd.px",
    "ashi/12fv.px": "ashi/statfin_pas_12fv.px",
    "ashi/13mp.px": "ashi/statfin_pas_13mp.px",
    "ashi/13mr.px": "ashi/statfin_pas_13mr.px",
    "ashi/13mt.px": "ashi/statin_pas_13mt.px",
    "ashi/13mv.px": "ashi/statfin_pas_13mv.px",
    "ashi/13np.px": "ashi/13np_2026m03.px",
    "ashi/13pz.px": "ashi/13pz_2025q4.px",
    "asyta/13dj.px": "asyta/13dj_2024.px",
    "asyta/13jw.px": "asyta/13jw_2024.px",
    "asyta/13jx.px": "asyta/13jx_2024.px",
    "asyta/13jy.px": "asyta/13jy_2024.px",
    "icte/14yc.px": "icte/14yc_2025.px",
    "jmhi/11m2.px": "jmhi/11m2_2025.px",
    "jmhi/11m5.px": "jmhi/11m5_2025q2.px",
    "klts/12aw.px": "klts/12aw_2023.px",
    "kora/12if.px": "kora/12if_2024.px",
    "kora/12ig.px": "kora/12ig_2024.px",
    "kora/12ih.px": "kora/12ih_2024.px",
    "kora/13p1.px": "kora/13p1_2024.px",
    "kora/13p2.px": "kora/13p2_2024.px",
    "kora/13p3.px": "kora/13p3_2024.px",
    "kora/13p4.px": "kora/13p4_2024.px",
    "kora/13tm.px": "kora/13tm_2024.px",
    "kora/14c7.px": "kora/statfi_pas_14c7_2024.px",
    "kora/14ca.px": "kora/statfinpas_14ca_2024.px",
    "kvhv/12yb.px": "kvhv/12yb_2024.px",
    "kvhv/141u.px": "kvhv/141u_2024.px",
    "opiskt/14ec.px": "opiskt/14ec_2019.px",
    "sekn/11ii.px": "sekn/statfinpas_sekn_pxt_11ii_2025q4.px",
    "sekn/11ik.px": "sekn/statfinpas_sekn_pxt_11ik_2025q4.px",
    "sekn/122a.px": "sekn/statfinpas_sekn_pxt_122a_2025q4.px",
    "syyttr/11if.px": "syyttr/11if_2024.px",
    "syyttr/126m.px": "syyttr/126m_2024.px",
    "syyttr/126n.px": "syyttr/126n_2024.px",
    "syyttr/126p.px": "syyttr/statfinpas_syyttr_pxt_126p_2023.px",
    "syyttr/13r7.px": "syyttr/statfinpas_syyttr_pxt_13r7_2023.px",
    "syyttr/13r8.px": "syyttr/statfinpas_syyttr_pxt_13r8_2023.px",
    "tkke/11qt.px": "tkke/statfinpas_11qt_2024.px",
    "tkke/11qz.px": "tkke/statfinpas_11qz_2024.px",
    "tkke/11r2.px": "tkke/statfinpas_11r2_2024.px",
    "tkke/11sa.px": "tkke/statfinpas_11sa_2024.px",
    "tkke/11sj.px": "tkke/statfinpas_11sj_2024.px",
    "tkke/11sq.px": "tkke/statfinpas_11sq_2024.px",
    "tkke/11ss.px": "tkke/statfinpas_11ss_2024.px",
    "tta/12fd.px": "tta/statfinpas_tta_pxt_12fd_2024q4.px",
    "tta/12fe.px": "tta/statfinpas_tta_pxt_12fe_2024.px",
    "tta/12kq.px": "tta/statfinpas_tta_pxt_12kq_2024.px",
    "tti/13jp.px": "tti/13jp_2024.px",
    "tti/13mm.px": "tti/13mm_2024.px",
    "tyti/13nx.px": "tyti/13nx_2024.px",
    "tyti/13ny.px": "tyti/13ny_2024.px",
    "vaerak/15al.px": "vaerak/15al_2024.px",
    "vaerak/15am.px": "vaerak/15am_2024.px",
    "vaerak/15an.px": "vaerak/15an_2024.px",
    "vtp/11sf.px": "vtp/statfinpas_vtp_pxt_11sf_2025.px",
    "vtp/11t4.px": "vtp/statfinpas_vtp_pxt_11t4_2024.px",
    "vtp/11ws.px": "vtp/statfinpas_vtp_pxt_11ws_2024.px",
    "vtp/11yx.px": "vtp/statfinpas_vtp_pxt_11yx_2025.px",
    "vtp/123h.px": "vtp/statfinpas_vtp_pxt_123h_2024.px",
    "vtp/123x.px": "vtp/statfinpas_vtp_pxt_123x_2025.px",
    "vtp/124l.px": "vtp/statfinpas_vtp_pxt_124l_2024.px",
    "vtp/129d.px": "vtp/statfinpas_vtp_pxt_129d_2025.px",
    "vtp/129i.px": "vtp/statfinpas_vtp_pxt_129i_2024.px",
    "vtp/152i.px": "vtp/statfinpas_vtp_pxt_152i_2025.px",
    "vtp/152j.px": "vtp/statfinpas_vtp_pxt_152_2025j.px",
    "vtp/158u.px": "vtp/statfinpas_vtp_pxt_158u_2024.px",
    "vtutk/13di.px": "vtutk/statfinpas_vtutk_pxt13di_2024.px",
}

# {our id: (YYYY-MM-DD, evidence)}: a person looked at the values that differ and accepts the archive's values.
ACCEPTED: dict[str, tuple[str, str]] = {}


def check(accepted: dict) -> None:
    """Raise ValueError and name each entry of ACCEPTED that is no moved table, or that has no real date or no
    evidence. Called at import: an entry lets values of the archive replace ours, so a bare name must not do it."""
    bad = []
    for name, entry in accepted.items():
        try:
            looked, evidence = entry
            if name not in MOVED:
                bad.append(f"{name}: not in MOVED")
            if _dt.date.fromisoformat(looked) > _dt.date.today():
                bad.append(f"{name}: the date {looked} is in the future")
            if len(evidence.strip()) < 40:
                bad.append(f"{name}: say what was compared, and where")
        except (TypeError, ValueError, AttributeError):
            bad.append(f"{name}: the entry must be (YYYY-MM-DD, evidence)")
    if bad:
        raise ValueError("list of accepted archive values refused: " + "; ".join(bad))


check(ACCEPTED)
