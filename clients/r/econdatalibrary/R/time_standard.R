# Standard time columns next to obs_date. Opt-in: no other function calls this file.
# The same rules as clients/python/econdl/_timestd.py; tests/fixtures/time_standard_cases.tsv holds both to one answer.

.EDL_MONTHS <- c(monthly = 1L, quarterly = 3L, `half-yearly` = 6L, annual = 12L)

# Where in the period obs_date sits (the same table as clients/python/econdl/_timerules.py; a test compares the two).
.EDL_FAMILY <- list(
  year_end_sub_start = "eurostat ecb oecd insee_bdm bis istat bls
    unctad_biotrademerch unctad_commoditypricea unctad_commoditypriceindicesa unctad_commoditypriceindicesm
    unctad_commoditypricem unctad_concentdiversindices unctad_contportthroughput unctad_cpi_annual
    unctad_curraccbalance unctad_exchangeratecrosstab unctad_fdiflowsstock unctad_gdpcomponent unctad_gdptotal
    unctad_gni unctad_lsci unctad_lscim unctad_merchantfleet unctad_merchvolumequarterly unctad_pci unctad_plsci
    unctad_popdependency unctad_poptotal unctad_portcalls unctad_portcallss unctad_remittances
    unctad_seabornetrade unctad_termsoftrade unctad_totandcomservicesquarterly unctad_trademerchbalance
    unctad_trademerchtotal unctad_tradepriceindicesq unctad_ucpia unctad_ucpim",
  start = "ilostat unesco_natmon unesco_sdg imf_commodity
    fao_ep fao_et fao_fo fao_ga fao_gb fao_ge fao_gf fao_gn fao_gr fao_gt fao_gy fao_ic fao_oa fao_pp fao_qa
    fao_qcl fao_ql fao_qp fao_rp",
  end = "abs
    imf_afrreo_direct imf_apdreo_direct imf_bop_direct imf_bopagg_direct imf_cofer_direct imf_cpi_direct
    imf_ctot_direct imf_dip_direct imf_eer_direct imf_er_direct imf_fas_direct imf_fd_direct imf_fdi_direct
    imf_fm_direct imf_fsibsis_direct imf_fsic_direct imf_fsicdm_direct imf_gfsbs_direct imf_gfscofog_direct
    imf_gfssfcp_direct imf_gfssoef_direct imf_gfssoo_direct imf_gfsssuc_direct imf_gsatf_direct imf_gslepm_direct
    imf_gslgrghts_direct imf_gsli_direct imf_gssdo_direct imf_hpd_direct imf_icsd_direct imf_imts_direct
    imf_irfcl_direct imf_ls_direct imf_mcdreo_direct imf_mfsdc_direct imf_mfsfmp_direct imf_mfsir_direct
    imf_mfsma_direct imf_mfsofc_direct imf_namain_direct imf_pi_direct imf_pip_direct imf_piwca_direct
    imf_psbs_direct imf_qgfs_direct imf_sdg_direct imf_whdreo_direct imf_world_direct",
  shared_year_end = "bfs dst hagstofa scb ssb statfin stat_estonia stat_latvia stat_slovenia cso ons_uk"
)
.EDL_FAMILY <- lapply(.EDL_FAMILY, function(x) strsplit(trimws(x), "[[:space:]]+")[[1]])

# Where the KEY of a row states the frequency code: "freq" = the dimension of that name; a number = the place among
# the parts of the key, cut at ":" and "." after the source name, from 0; -1 is the last part.
.EDL_KEY_FREQUENCY <- c(eurostat = "freq", istat = "freq", bis = "0", ecb = "1", imf_commodity = "1", abs = "-1",
  imf_bop_direct = "3", imf_cpi_direct = "3", imf_gsatf_direct = "3", imf_gslepm_direct = "3",
  imf_gssdo_direct = "4", imf_sdg_direct = "7", imf_namain_direct = "10", imf_imts_direct = "3",
  imf_qgfs_direct = "3", imf_dip_direct = "4", imf_gsli_direct = "4", imf_pip_direct = "5")
.edl_rest <- setdiff(grep("^imf_.*_direct$", .EDL_FAMILY$end, value = TRUE), names(.EDL_KEY_FREQUENCY))
.EDL_KEY_FREQUENCY[.edl_rest] <- "2"
# The rows of ilostat do not state it, but the id of the indicator does: CPI_NCYR_COI_RT_M.
.EDL_ID_FREQUENCY <- "ilostat"
# The whole data set has one frequency.
.edl_rest <- grep("^(unctad|fao|unesco)_", unlist(.EDL_FAMILY), value = TRUE)
.EDL_SOURCE_FREQUENCY <- stats::setNames(rep("annual", length(.edl_rest)), .edl_rest)
.EDL_SOURCE_FREQUENCY[c("unctad_lsci", "unctad_plsci", "unctad_merchvolumequarterly", "unctad_totandcomservicesquarterly",
                        "unctad_tradepriceindicesq")] <- "quarterly"
.EDL_SOURCE_FREQUENCY[c("unctad_lscim", "unctad_commoditypricem", "unctad_commoditypriceindicesm", "unctad_ucpim")] <-
  "monthly"
.EDL_SOURCE_FREQUENCY["unctad_portcallss"] <- "half-yearly"
rm(.edl_rest)
# The publisher's year can be a financial year (July to June), and the label does not say which.
.EDL_FINANCIAL_YEARS <- "abs"

# Tables whose stored date is known to be wrong (WRONG_DATES in _timerules.py; a test compares the two). The list is as
# old as this date.
.EDL_WRONG_AS_OF <- "2026-12-23"
.EDL_WRONG <- list(
  cbs_nl = list(all = "
    03722GLD 07223ENG 37129 37169ewl 37237 37282 37333 37436 37450 37763 60046eng 60046ned 60047ned 70017
    70017eng 70772ned 70844ned 71020ned 71038ned 71040ned 71041ned 71051ned 71206ned 71244NED 71421ned
    71489ned 71772ned 71775ned 71885ned 80004ned 80006eng 80029ned 80066eng 80066ned 80190ned 80232ned
    80339ned 80352ned 80396ned 80447eng 80447ned 81010eng 81010ned 81260ned 81261ned 81262ned 81263ned
    81298ned 81482ned 81560NED 81569NED 81571NED 81574NED 81976NED 82306NED 82307NED 82810NED 82811NED
    82926NED 82927NED 82928NED 82967NED 82968NED 82969NED 83002NED 83028NED 83216NED 83217NED 83218NED
    83282NED 83285NED 83286NED 83305NED 83926ENG 83926NED 84137NED 84140NED 84317NED 84318NED 84319NED
    84553NED 84754NED 85005NED 85011NED 85071NED 85094NED 85095NED 85102NED 85427ENG 85427NED 85428ENG
    85428NED 85429ENG 85429NED 85430NED 85431NED 85432NED 85433NED 85519NED 85534NED 85566NED 85680ENG
    85680NED 85681ENG 85681NED 85682ENG 85682NED 85683ENG 85683NED", `07-31` = "
    37117 37137emi 37448 37456 37456eng 37488 37488eng 60009 60010 60020 70045 70087ned 70140eng 70140ned
    70254NED 70699eng 70699ned 70703ned 70742ned 70840ned 70895ENG 70895ned 7110_96 71291ned 71292ned
    71293ned 71294ned 71300ned 71303ned 71304ned 71309ned 71311eng 71311ned 71313eng 71313ned 71469ned
    71470ned 71540ned 71813ned 71882eng 71882ned 71988ned 7219WEER 7258BAAN 7313MTSR 7331 80068ned 80182ned
    80370eng 80453ned 81135eng 81135ned 81431ENG 81431ned 81432ENG 81432ned 81433ENG 81433ned 81434ENG
    81434ned 81462ENG 81462ned 81463ENG 81463ned 81464ENG 81464ned 81565NED 83075NED 83136NED CDIENST1"),
  hagstofa = list(all = "MAN02007.px"),
  scb = list(all = "MotFlyktLanBAS MotFlyktAldBAS MotFlyktUtbBAS Adopterade AdopteradeCKM")
)
.EDL_KEY <- list(
  year = "tid time aika year ar \u00e5r \u00e1r aar aasta vuosi leto jahr gads gadi gadu ann\u00e9e a\u00f1o jaar
    perioden periods tidsperiod tijd",
  month = "month manad m\u00e5nad maaned m\u00e5ned maned manudur m\u00e1nu\u00f0ur kuukausi kk mesec kuu monat
    menesis menesi m\u0113nesis maand maanden",
  quarter = "quarter kvartal kvartaal quartal neljannes nelj\u00e4nnes ceturksnis kwartaal
    \u00e1rsfj\u00f3r\u00f0ungur arsfjordungur \u010detrtletje cetrtletje"
)
.EDL_KEY <- lapply(.EDL_KEY, function(x) strsplit(trimws(x), "[[:space:]]+")[[1]])

.edl_lower <- function(x) chartr("ABCDEFGHIJKLMNOPQRSTUVWXYZ\u00c5\u00c1\u00c9\u00d1\u00d0\u00da\u00d3\u00cd\u00c4\u010c\u0112",
                                 "abcdefghijklmnopqrstuvwxyz\u00e5\u00e1\u00e9\u00f1\u00f0\u00fa\u00f3\u00ed\u00e4\u010d\u0113",
                                 enc2utf8(x))
# list(source = c(table in lower case = rows)), and all of them in one vector
.EDL_WRONG <- lapply(.EDL_WRONG, function(w) unlist(unname(lapply(names(w), function(rows) {
  t <- strsplit(trimws(w[[rows]]), "[[:space:]]+")[[1]]
  stats::setNames(rep(rows, length(t)), .edl_lower(t))
}))))
.EDL_WRONG_ANY <- unlist(unname(.EDL_WRONG))
.edl_strip <- function(sid, source) if (startsWith(sid, paste0(source, ":"))) substring(sid, nchar(source) + 2) else sid
.edl_cut <- function(x, at) strsplit(x, at, perl = TRUE)[[1]]

# "all", "07-31", "table?" (the table is not named, so no date is safe) or "".
.edl_known_wrong <- function(source, sid, cid) {
  names <- if (nzchar(source)) .EDL_WRONG[[source]] else .EDL_WRONG_ANY
  found <- names[intersect(names(names), .edl_cut(.edl_lower(paste0(sid, ":", cid)), ":"))]
  if (length(found)) return(if ("all" %in% found) "all" else "07-31")
  if (source == "cbs_nl" && !nzchar(cid) && !grepl("^[0-9]{4,5}[A-Za-z]*(:|$)", .edl_strip(sid, source)))
    return("table?")
  ""
}

# Years of a time dimension inside the key, and "month" or "quarter" when the key holds a part of the year.
.edl_key_axes <- function(sid) {
  years <- numeric(0); part <- ""
  if (grepl("=", sid, fixed = TRUE)) for (piece in strsplit(sid, ":", fixed = TRUE)[[1]]) {
    if (!grepl("=", piece, fixed = TRUE)) next
    name <- .edl_lower(trimws(sub("=.*$", "", piece))); val <- trimws(sub("^[^=]*=", "", piece))
    if (name %in% .EDL_KEY$year) {
      if (grepl("^[0-9]{4}([MQKHWmqkhw-]?[0-9]{1,2})?$", val)) {
        y <- as.numeric(substr(val, 1, 4))
        if (y >= 1000 && y < 2200) years <- c(years, y)
      }
    } else if (name %in% .EDL_KEY$month) part <- "month"
    else if (name %in% .EDL_KEY$quarter && !nzchar(part)) part <- "quarter"
  }
  list(years = years, part = part)
}

.EDL_ALIASES <- c(D = "daily", B = "daily", W = "weekly", M = "monthly", Q = "quarterly", S = "half-yearly",
                  H = "half-yearly", A = "annual", Y = "annual")

# The frequency that the publisher states for this series: a word, "?" when it cannot be used, or "".
.edl_stated <- function(source, sid, cid) {
  if (source %in% names(.EDL_SOURCE_FREQUENCY)) return(.EDL_SOURCE_FREQUENCY[[source]])
  codes <- character(0)
  if (source %in% .EDL_ID_FREQUENCY) {
    for (x in c(sid, cid)) {
      stem <- sub("[:#].*$", "", .edl_strip(x, source))
      if (grepl("_[A-Z]$", stem, perl = TRUE)) codes <- c(codes, substring(stem, nchar(stem)))
    }
  } else if (source %in% names(.EDL_KEY_FREQUENCY)) {
    place <- .EDL_KEY_FREQUENCY[[source]]
    x <- .edl_strip(sid, source)
    if (place == "freq") {
      p <- strsplit(x, ":", fixed = TRUE)[[1]]
      codes <- toupper(trimws(substring(p[.edl_lower(substr(p, 1, 5)) == "freq="], 6)))
    } else {
      p <- .edl_cut(paste0(x, ":."), "[:.]")                      # the end mark keeps empty last parts
      p <- p[-length(p)]
      place <- as.integer(place)
      at <- if (place < 0) length(p) + 1 + place else place + 1
      if (at >= 1 && at <= length(p) && grepl("^[A-Z]$", p[at], perl = TRUE)) codes <- p[at]
    }
  }
  if (!length(codes)) return("")
  words <- unique(ifelse(codes %in% names(.EDL_ALIASES), .EDL_ALIASES[codes], "?"))
  if (length(words) == 1) words else "?"
}

.edl_family <- function(source) {
  hit <- names(.EDL_FAMILY)[vapply(.EDL_FAMILY, function(s) source %in% s, logical(1))]
  if (length(hit)) hit else ""
}

# Month index (year * 12 + month - 1) and back to the first day of that month.
.edl_mi <- function(d) { p <- as.POSIXlt(d); (p$year + 1900) * 12 + p$mon }
.edl_first <- function(i) as.Date(ISOdate(i %/% 12, i %% 12 + 1, 1, tz = "UTC"))
.edl_dom <- function(d) as.POSIXlt(d)$mday
.edl_wday <- function(d) (as.POSIXlt(d)$wday + 6) %% 7               # 0 = Monday
.edl_is_month_end <- function(d) .edl_dom(d + 1) == 1

.edl_freq_word <- function(f) {
  f <- trimws(f)
  w <- if (toupper(f) %in% names(.EDL_ALIASES)) .EDL_ALIASES[[toupper(f)]] else tolower(f)
  if (!w %in% c("daily", "weekly", names(.EDL_MONTHS))) stop("econdatalibrary: unknown frequency '", f, "'")
  w
}

.edl_looks_daily <- function(gaps) {
  n <- length(gaps)
  n >= 5 && sort(gaps)[n %/% 2 + 1] == 1 && sum(gaps <= 5) >= 0.9 * n
}

.edl_has_run <- function(gaps, unit) {
  r <- rle(gaps)
  any(r$lengths >= 3 & r$values > unit)
}

.edl_week_stamp <- function(d, family) {
  if (family %in% c("year_end_sub_start", "start", "shared_year_end") && .edl_wday(d[1]) == 0) "start"
  else if (family == "end" && .edl_wday(d[1]) == 6) "end" else NA_character_
}

# The two functions below return list(frequency, stamp, basis, reason), each as long as d (sorted, distinct dates).
.edl_answer <- function(n, freq, stamp, basis, reason)
  list(frequency = rep(freq, n), stamp = rep(stamp, n), basis = rep(basis, n), reason = rep(reason, n))
.edl_none <- function(n, reason) .edl_answer(n, NA_character_, NA_character_, NA_character_, reason)

# The frequency is stated. Every date must fit it, or the series gets no period.
.edl_check <- function(d, family, freq, basis) {
  n <- length(d)
  if (freq == "daily") return(.edl_answer(n, "daily", "date", basis, ""))
  if (freq == "weekly") {
    if (any(as.numeric(diff(d)) %% 7 != 0)) return(.edl_none(n, "frequency_conflict"))
    stamp <- .edl_week_stamp(d, family)
    return(.edl_answer(n, "weekly", stamp, basis, if (is.na(stamp)) "week_first_day_not_known" else ""))
  }
  use <- rep(TRUE, n)
  if (family %in% c("year_end_sub_start", "shared_year_end")) {
    year_end <- format(d, "%m-%d") == "12-31"
    if (freq == "annual") {
      if (!all(year_end)) return(.edl_none(n, "date_does_not_fit_the_declared_rule"))
      if (family == "shared_year_end")
        return(.edl_answer(n, "annual", NA_character_, basis, "school_year_has_the_same_date"))
      return(.edl_answer(n, "annual", "end", basis, ""))
    }
    # The caller stated months; a yearly average in the same series (bls) is not one of them.
    if (basis == "user") use <- !year_end
    stamp <- "start"
  } else if (nzchar(family)) stamp <- if (family == "start") "start" else "end"
  else if (all(.edl_dom(d) == 1)) stamp <- "start"
  else if (all(.edl_is_month_end(d))) stamp <- "end"
  else return(.edl_none(n, "frequency_conflict"))
  out <- .edl_none(n, "date_does_not_fit_the_declared_rule")
  if (!any(use)) return(out)
  r <- d[use]
  if (all(if (stamp == "start") .edl_dom(r) == 1 else .edl_is_month_end(r))) {
    if (any((.edl_mi(r) + (stamp == "end")) %% .EDL_MONTHS[[freq]] != 0))
      out$reason[use] <- if (nzchar(family)) "frequency_conflict" else "not_a_calendar_period"
    else {
      out$frequency[use] <- freq; out$stamp[use] <- stamp; out$basis[use] <- basis; out$reason[use] <- ""
    }
  }
  out
}

# The frequency is not stated: read it from the gaps. The basis is "inferred", and a doubt gives no period.
.edl_infer <- function(d, family) {
  n <- length(d)
  no <- function(reason) .edl_none(n, reason)
  gaps <- as.numeric(diff(d))
  if (.edl_looks_daily(gaps)) {
    if (.edl_has_run(ifelse(gaps >= 7, 7, 1), 1)) return(no("mixed_frequency"))
    return(.edl_answer(n, "daily", "date", "inferred", ""))
  }
  if (sum(gaps == 7) >= 3 && all(gaps %% 7 == 0)) {
    if (any(gaps != 7)) return(no("mixed_frequency"))
    stamp <- .edl_week_stamp(d, family)
    return(.edl_answer(n, "weekly", stamp, "inferred", if (is.na(stamp)) "week_first_day_not_known" else ""))
  }
  year_end <- sum(format(d, "%m-%d") == "12-31")
  ends_year <- family %in% c("year_end_sub_start", "shared_year_end")
  if (ends_year && year_end > 0) {
    if (year_end != n) return(no("31_december_can_be_a_year_or_a_day"))
    if (family == "shared_year_end")
      return(.edl_answer(n, "annual", NA_character_, "inferred", "school_year_has_the_same_date"))
  }
  if (all(.edl_dom(d) == 1)) stamp <- "start"
  else if (all(.edl_is_month_end(d))) stamp <- "end"
  else return(no(if (n < 5) "too_few_dates" else "irregular"))
  bad <- "date_does_not_fit_the_declared_rule"
  if ((family == "end" && stamp == "start") || (family == "start" && stamp == "end") ||
      (ends_year && stamp == "end" && year_end == 0)) return(no(bad))
  i <- .edl_mi(d)
  if (n < 3) return(no("too_few_dates"))
  g <- diff(i)
  u <- min(g)
  if (!u %in% .EDL_MONTHS) return(no(sprintf("step_of_%d_months", as.integer(u))))
  if (sum(g == u) < (if (u == 12) 2 else 3)) return(no("too_few_dates"))
  if (.edl_has_run(g, u) || (u < 12 && any(g != u))) return(no("mixed_frequency"))
  if (any(g %% u != 0)) return(no("irregular"))
  if ((i[1] + (stamp == "end")) %% u != 0) return(no("not_a_calendar_period"))
  if (ends_year && u == 12 && stamp == "start") return(no(bad))
  .edl_answer(n, names(.EDL_MONTHS)[match(u, .EDL_MONTHS)], stamp, "inferred", "")
}

# A rule for a whole source must agree with the gaps of each series: the smallest step is one period.
.edl_source_rule_fits <- function(d, freq, stamp) {
  if (freq == "daily") return(.edl_looks_daily(as.numeric(diff(d))))
  if (freq == "weekly") {
    unit <- 7
    at <- as.numeric(d) - (if (stamp == "within") .edl_wday(d) else 0)
  } else {
    unit <- .EDL_MONTHS[[freq]]
    at <- .edl_mi(d)
    if (stamp == "within") at <- at %/% unit * unit
  }
  g <- diff(at)
  sum(g == unit) >= 2 && all(g != 0 & g %% unit == 0)
}

# First and last day of the period of each date; NA where the label does not fit the stamp.
.edl_span <- function(d, freq, stamp) {
  if (freq == "daily") return(list(d, d))
  if (freq == "weekly") {
    first <- switch(stamp, start = d, end = d - 6, within = d - .edl_wday(d))
    return(list(first, first + 6))
  }
  u <- .EDL_MONTHS[[freq]]
  i <- .edl_mi(d)
  ok <- switch(stamp, start = .edl_dom(d) == 1, end = .edl_is_month_end(d), within = rep(TRUE, length(d)))
  i <- switch(stamp, start = i, end = i + 1 - u, within = i %/% u * u)
  first <- .edl_first(i); last <- .edl_first(i + u) - 1
  first[!ok] <- NA; last[!ok] <- NA
  list(first, last)
}

.EDL_TIME_COLUMNS <- c("period_start", "period_end", "frequency", "time_stamp", "time_basis", "time_reason", "future",
                       "not_ended")

# The source, catalogue id and name of each row. The same inner key in two sources is two series.
.edl_ids <- function(df, catalog_id = NULL) {
  id <- as.character(df$series_id)
  asked <- attr(df, "edl_request")
  if (is.null(catalog_id) && !is.null(asked) && identical(asked$rows, nrow(df))) catalog_id <- asked$id
  cid <- if (is.null(catalog_id)) rep("", length(id)) else if (is.null(names(catalog_id)))
    rep(as.character(catalog_id)[1], length(id)) else unname(as.character(catalog_id)[match(id, names(catalog_id))])
  cid[is.na(cid)] <- ""
  src <- if ("source" %in% names(df)) trimws(as.character(df$source)) else rep("", length(id))
  src[is.na(src)] <- ""
  first <- sub(":.*$", "", id)
  known <- first %in% c(unlist(.EDL_FAMILY), names(.EDL_WRONG))
  src <- ifelse(nzchar(src), src, ifelse(known, first, sub(":.*$", "", cid)))
  data.frame(id = id, cid = cid, source = src, stringsAsFactors = FALSE,
             name = ifelse(!nzchar(src) | startsWith(id, paste0(src, ":")), id, paste0(src, ":", id)))
}
.edl_some <- function(x, n) paste0(paste(utils::head(x, n), collapse = ", "),
                                   if (length(x) > n) paste(" and", length(x) - n, "more"))

#' Add standard time columns to a tidy data frame.
#'
#' `obs_date` is the first day of the period in some sources and the last day in others. This function adds the
#' first and last day of the period. `obs_date` and `value` do not change. A period that is not known stays NA
#' and `time_reason` says why.
#'
#' @param df A data frame with `series_id` and `obs_date`, as `edl_series()` returns it.
#' @param rules Named list: name = a series id or a source, value = c(frequency, stamp). Stamp is "start"
#'   (obs_date is the first day), "end" (the last day) or "within" (the calendar period that contains obs_date).
#'   A rule for a source is used only for the series whose dates fit it.
#' @param frequencies Named character vector: series id -> A, S, Q, M, W or D, when you know it.
#' @param as_of The day that `future` and `not_ended` are measured against.
#' @param catalog_id The id you downloaded, such as "cbs_nl:85071NED", or a named vector (series id -> id). A
#'   complete frame from `edl_series()` knows it. Pass it for a part of a frame, or for frames that you put
#'   together: in many tables the rows carry only the key inside the table, and then the table cannot be seen.
#' @return `df` with period_start, period_end, frequency, time_stamp, time_basis ("declared": the publisher states
#'   the frequency; "user": you stated it; "inferred": read from the gaps between the dates), time_reason, future
#'   (the period starts after `as_of`) and not_ended (it ends on `as_of` or later).
#' @export
edl_time_standard <- function(df, rules = list(), frequencies = character(0), as_of = Sys.Date(), catalog_id = NULL) {
  stopifnot(is.data.frame(df), all(c("series_id", "obs_date") %in% names(df)))
  if (any(.EDL_TIME_COLUMNS %in% names(df))) stop("econdatalibrary: the frame already has time columns")
  for (rule in rules) if (length(rule) != 2 || !rule[[2]] %in% c("start", "end", "within"))
    stop("econdatalibrary: a rule is c(frequency, stamp) with stamp start, end or within")
  rules <- lapply(rules, function(r) c(.edl_freq_word(r[[1]]), r[[2]]))
  known_all <- vapply(as.list(frequencies), .edl_freq_word, "")
  n <- nrow(df)
  ids <- .edl_ids(df, catalog_id)
  if (inherits(df$obs_date, c("Date", "POSIXt"))) {
    day <- as.Date(df$obs_date)
    reason <- ifelse(is.na(day), "no_date", "")
  } else {
    text <- as.character(df$obs_date)
    good <- grepl("^[0-9]{4}-[0-9]{2}-[0-9]{2}([T ].*)?$", text) & !startsWith(paste0(text, " "), "0000")
    day <- as.Date(ifelse(good, substr(text, 1, 10), NA), format = "%Y-%m-%d")
    reason <- ifelse(is.na(text), "no_date", ifelse(is.na(day), "unreadable_date", ""))
  }
  first <- last <- rep(as.Date(NA), n)
  freq <- stamp <- basis <- rep(NA_character_, n)
  reason[!is.na(day) & as.POSIXlt(day)$year + 1900 >= 2200] <- "not_a_real_year"
  wrong_text <- paste0("no_valid_period_known_wrong_date (list of ", .EDL_WRONG_AS_OF, ")")
  for (at in split(seq_len(n), factor(ids$name, unique(ids$name)))) {
    s <- ids$id[at[1]]; src <- ids$source[at[1]]; cid <- ids$cid[at[1]]; name <- ids$name[at[1]]
    at <- at[!nzchar(reason[at])]
    if (!length(at)) next
    # A stored date that is known to be wrong is not a period. This comes before every rule.
    wrong <- .edl_known_wrong(src, s, cid)
    axes <- .edl_key_axes(s)
    key <- paste0(":", s)
    why <- rep("", length(at))
    if (length(axes$years)) why[!(as.POSIXlt(day[at])$year + 1900) %in% axes$years] <-
      "no_valid_period_other_year_in_the_key"
    if (grepl("|SPAN=", key, fixed = TRUE) || grepl(":period_span=", key, fixed = TRUE))
      why[] <- "no_valid_period_several_years_or_part_of_a_year"
    if (grepl(":period_undated=", key, fixed = TRUE)) why[] <- "no_valid_period_publisher_gives_no_date"
    if (wrong == "table?") why[] <- "no_valid_period_table_not_named"
    if (wrong == "07-31") why[format(day[at], "%m-%d") == "07-31"] <- wrong_text
    if (wrong == "all") why[] <- wrong_text
    reason[at] <- why
    at <- at[!nzchar(why)]
    if (!length(at)) next
    d <- sort(unique(day[at])); k <- length(d)
    own <- if (!is.null(rules[[s]])) rules[[s]] else rules[[name]]
    rule <- own
    for (r in c(if (nzchar(cid)) cid, if (nzchar(src)) src else sub(":.*$", "", s)))
      if (is.null(rule)) rule <- rules[[r]]
    known <- c(known_all[names(known_all) == s], known_all[names(known_all) == name], "")[[1]]
    stated <- .edl_stated(src, s, cid)
    said <- if (is.null(rule)) known else rule[1]
    if (stated == "?") cl <- .edl_none(k, "frequency_code_not_read")
    else if (nzchar(stated) && nzchar(said) && stated != said) cl <- .edl_none(k, "frequency_conflict")
    else if (!is.null(rule)) {
      cl <- .edl_answer(k, rule[1], rule[2], "user", "")
      if (is.null(own) && k != length(at)) cl <- .edl_none(k, "same_date_more_than_once")
      else if (is.null(own) && !nzchar(stated) && !.edl_source_rule_fits(d, rule[1], rule[2]))
        cl <- .edl_none(k, "source_rule_does_not_fit_the_dates")
      else {
        sp <- .edl_span(d, rule[1], rule[2])
        if (!anyNA(sp[[1]]) && any(sp[[1]][-1] <= sp[[2]][-k]))
          cl <- .edl_none(k, "stated_rule_gives_periods_that_overlap")
      }
    } else if (k != length(at)) cl <- .edl_none(k, "same_date_more_than_once")
    else if (stated == "annual" && src %in% .EDL_FINANCIAL_YEARS) cl <- .edl_none(k, "year_can_be_a_financial_year")
    else if (nzchar(stated)) cl <- .edl_check(d, .edl_family(src), stated, "declared")
    else if (nzchar(known)) cl <- .edl_check(d, .edl_family(src), known, "user")
    else cl <- .edl_infer(d, .edl_family(src))
    longer <- switch(axes$part, month = c("quarterly", "half-yearly", "annual"), quarter = c("half-yearly", "annual"),
                     character(0))
    p <- cl$frequency %in% longer
    cl$frequency[p] <- cl$stamp[p] <- cl$basis[p] <- NA
    cl$reason[p] <- "no_valid_period_part_of_the_year_in_the_key"
    j <- match(day[at], d)
    freq[at] <- cl$frequency[j]; stamp[at] <- cl$stamp[j]; basis[at] <- cl$basis[j]; reason[at] <- cl$reason[j]
    a <- at[!is.na(freq[at]) & !is.na(stamp[at])]                   # one series has at most one frequency and stamp
    if (!length(a)) next
    sp <- .edl_span(day[a], freq[a[1]], if (stamp[a[1]] == "date") "start" else stamp[a[1]])
    first[a] <- sp[[1]]; last[a] <- sp[[2]]
    b <- a[is.na(first[a])]
    freq[b] <- stamp[b] <- basis[b] <- NA
    reason[b] <- "date_does_not_fit_the_stated_rule"
  }
  as_of <- as.Date(as_of)
  real <- !is.na(day) & !startsWith(reason, "no_valid_period") & reason != "not_a_real_year"
  real[reason == "no_valid_period_part_of_the_year_in_the_key"] <- TRUE
  df$period_start <- first; df$period_end <- last; df$frequency <- freq; df$time_stamp <- stamp
  df$time_basis <- basis; df$time_reason <- reason
  df$future <- ifelse(real, as.numeric(ifelse(is.na(first), day, first)) > as.numeric(as_of), NA)
  df$not_ended <- last >= as_of
  attr(df, "edl_time_rules") <- c(vapply(rules, paste, "", collapse = ", "),
                                  vapply(known_all, paste, "", "(frequency only)"))
  if (n && any(!nzchar(ids$source))) warning("econdatalibrary: the source of ", length(unique(ids$name[!nzchar(ids$source)])),
    " series is not known, so tables with known wrong dates cannot be seen. Pass catalog_id= or a source column: ",
    .edl_some(unique(ids$name[!nzchar(ids$source)]), 5), call. = FALSE)
  guess <- unique(ids$name[basis %in% "inferred"])
  if (length(guess)) warning("econdatalibrary: the frequency of ", length(guess), " series was read from the gaps between ",
    "the dates (time_basis 'inferred') and can be wrong: ", .edl_some(guess, 5), call. = FALSE)
  df
}

#' Join series on the period, not on equal dates.
#'
#' An annual series stored as 1 January and one stored as 31 December meet in the same row. The function stops
#' when a period is not known, when frequencies differ and `frequency` does not choose one, when two series use
#' different calendars, or when a series has two values for one period. Nothing is filled or averaged.
#'
#' A row holds the values OF a period, not the values that were known IN it: publishers release later and revise. A
#' test of a trading or forecasting rule on this frame therefore looks ahead.
#'
#' @param df A tidy data frame with `value`; time columns are added when absent.
#' @param frequency Keep the series of this frequency. The others are left out with a warning.
#' @param basis Which answers to accept; add "inferred" to accept a frequency read from the dates.
#' @param on_unknown "raise", or "drop" (with a warning) to leave out rows with no accepted period.
#' @param ... Passed to [edl_time_standard()]; an error when `df` already has the time columns.
#' @return A data frame: period_start, period_end, frequency, future, not_ended and one column per series, named
#'   source:series_id. Attribute `edl_time_dropped` lists each series that was left out, whole or in part, with the
#'   reason and the number of rows; `edl_time_rules` lists the rules that were used.
#' @export
edl_join_periods <- function(df, frequency = NULL, basis = c("declared", "user"),
                             on_unknown = c("raise", "drop"), ...) {
  on_unknown <- match.arg(on_unknown)
  stopifnot("value" %in% names(df), all(basis %in% c("declared", "user", "inferred")))
  if (all(.EDL_TIME_COLUMNS %in% names(df))) {
    if (length(list(...))) stop("econdatalibrary: the frame already has the time columns, so ",
                                paste(names(list(...)), collapse = ", "), " would change nothing; pass it to edl_time_standard()")
  } else df <- edl_time_standard(df, ...)
  rules_used <- attr(df, "edl_time_rules")
  name <- .edl_ids(df)$name
  if (!is.null(frequency)) frequency <- .edl_freq_word(frequency)
  why <- ifelse(is.na(df$period_start) | !df$time_basis %in% basis,
                ifelse(nzchar(df$time_reason), df$time_reason, paste0("basis_", df$time_basis, "_not_accepted")), "")
  other <- !nzchar(why) & !is.null(frequency) & !df$frequency %in% frequency
  why[other] <- paste0("frequency_is_", df$frequency[other])
  count <- function(at) if (any(at)) {
    d <- stats::aggregate(list(rows = rep(1L, sum(at))), list(series = name[at], reason = why[at]), sum)
    d[order(match(d$series, name)), , drop = FALSE]
  }
  text <- function(d) .edl_some(paste0(d$series, ": ", d$reason, " (", d$rows, " rows)"), 20)
  bad <- count(nzchar(why) & !other)
  if (!is.null(bad)) {
    msg <- paste0("econdatalibrary: rows with no accepted period: ", text(bad))
    if (on_unknown == "raise") stop(msg)
    warning(msg, call. = FALSE)
  }
  left <- count(other)
  if (!is.null(left)) warning("econdatalibrary: left out series that are not ", frequency, ": ", text(left), call. = FALSE)
  keep <- !nzchar(why)
  df <- df[keep, , drop = FALSE]; name <- name[keep]
  f <- unique(df$frequency)
  if (length(f) > 1) stop("econdatalibrary: the series have different frequencies (", paste(sort(f), collapse = ", "),
                          "); choose one with frequency=")
  if (length(f) == 1 && f != "daily") {
    phase <- if (f == "weekly") .edl_wday(df$period_start) else .edl_mi(df$period_start) %% .EDL_MONTHS[[f]]
    if (length(unique(phase)) > 1) stop("econdatalibrary: the series use different calendars")
  }
  if (anyDuplicated(data.frame(name, df$period_start))) stop("econdatalibrary: a series has two values for one period")
  keys <- unique(df[c("period_start", "period_end", "frequency")])
  keys <- keys[order(keys$period_start), , drop = FALSE]
  for (flag in c("future", "not_ended")) keys[[flag]] <- keys$period_start %in% df$period_start[df[[flag]] %in% TRUE]
  for (s in unique(name)) keys[[s]] <- df$value[name == s][match(keys$period_start, df$period_start[name == s])]
  rownames(keys) <- NULL
  attr(keys, "edl_time_rules") <- rules_used
  attr(keys, "edl_time_dropped") <- rbind(bad, left)
  attr(keys, "edl_request") <- NULL
  keys
}
