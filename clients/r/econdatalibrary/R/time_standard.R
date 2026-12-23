# Standard time columns next to obs_date. Opt-in: no other function calls this file.
# The same rules as clients/python/econdl/_timestd.py; tests/data/time_standard_cases.tsv holds both to one answer.

.EDL_MONTHS <- c(monthly = 1L, quarterly = 3L, `half-yearly` = 6L, annual = 12L)

# Declared rules (the same table as clients/python/econdl/_timerules.py; a test compares the two).
.EDL_FAMILY <- list(
  year_end_sub_start = "eurostat ecb oecd insee_bdm bis istat bls
    unctad_biotrademerch unctad_commoditypricea unctad_commoditypriceindicesa unctad_commoditypriceindicesm
    unctad_commoditypricem unctad_concentdiversindices unctad_contportthroughput unctad_cpi_annual
    unctad_curraccbalance unctad_exchangeratecrosstab unctad_fdiflowsstock unctad_gdpcomponent unctad_gdptotal
    unctad_gni unctad_lsci unctad_lscim unctad_merchantfleet unctad_merchvolumequarterly unctad_pci unctad_plsci
    unctad_popdependency unctad_poptotal unctad_portcalls unctad_portcallss unctad_remittances
    unctad_seabornetrade unctad_termsoftrade unctad_totandcomservicesquarterly unctad_trademerchbalance
    unctad_trademerchtotal unctad_tradepriceindicesq unctad_ucpia unctad_ucpim",
  start = "ilostat unesco_natmon unesco_sdg imf_commodity imf_fiscaldecentralization imf_hpdd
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

# Tables whose stored date is known to be wrong (WRONG_DATES in _timerules.py; a test compares the two).
.EDL_WRONG <- list(
  cbs_nl = list(all = "
    03722GLD 37129 37169ewl 37282 37436 37450 60046eng 60046ned 60047ned 70772ned 70844ned 71020ned
    71038ned 71040ned 71041ned 71051ned 71244NED 71421ned 71489ned 71772ned 71775ned 71885ned 80004ned
    80066eng 80066ned 80190ned 80339ned 80352ned 80396ned 80447eng 80447ned 81010eng 81010ned 81976NED
    82810NED 82811NED 82926NED 82927NED 82928NED 83002NED 83216NED 83217NED 83218NED 83282NED 83285NED
    83286NED 83305NED 84140NED 84317NED 84318NED 84319NED 85011NED 85071NED 85534NED", `07-31` = "
    37117 37137emi 37448 37456 37456eng 37488 37488eng 60009 60010 60020 70045 70087ned 70140eng 70140ned
    70254NED 70699eng 70699ned 70703ned 70742ned 70840ned 70895ENG 70895ned 7110_96 71291ned 71292ned
    71293ned 71294ned 71300ned 71303ned 71304ned 71309ned 71311eng 71311ned 71313eng 71313ned 71469ned
    71470ned 71540ned 71813ned 71882eng 71882ned 71988ned 7219WEER 7258BAAN 7313MTSR 7331 80068ned 80182ned
    80370eng 80453ned 81135eng 81135ned 81431ENG 81431ned 81432ENG 81432ned 81433ENG 81433ned 81434ENG
    81434ned 81462ENG 81462ned 81463ENG 81463ned 81464ENG 81464ned 81565NED 81574NED 83075NED 83136NED
    CDIENST1"),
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

.edl_known_wrong <- function(source, sid, cid) {
  path <- paste0(":", sid, ":", cid, ":")
  for (w in (if (source %in% names(.EDL_WRONG)) .EDL_WRONG[source] else if (nzchar(source)) list() else .EDL_WRONG))
    for (rows in names(w)) for (name in strsplit(trimws(w[[rows]]), "[[:space:]]+")[[1]])
      if (grepl(paste0(":", name, ":"), path, fixed = TRUE)) return(rows)
  if (source == "cbs_nl" && !nzchar(cid) && !grepl("^\\d{4,5}[A-Za-z]*(:|$)", sub("^cbs_nl:", "", sid), perl = TRUE))
    return("table?")
  ""
}

.edl_key_axes <- function(sid) {
  years <- numeric(0); part <- ""
  if (grepl("=", sid, fixed = TRUE)) for (piece in strsplit(sid, ":", fixed = TRUE)[[1]]) {
    if (!grepl("=", piece, fixed = TRUE)) next
    name <- tolower(trimws(sub("=.*$", "", piece))); val <- trimws(sub("^[^=]*=", "", piece))
    if (name %in% .EDL_KEY$year) {
      if (grepl("^\\d{4}([MQKHW-]?\\d{1,2})?$", val, ignore.case = TRUE, perl = TRUE)) {
        y <- as.numeric(substr(val, 1, 4))
        if (y >= 1000 && y < 2200) years <- c(years, y)
      }
    } else if (name %in% .EDL_KEY$month) part <- "month"
    else if (name %in% .EDL_KEY$quarter && !nzchar(part)) part <- "quarter"
  }
  list(years = years, part = part)
}

.edl_family <- function(source) {
  hit <- names(.EDL_FAMILY)[vapply(.EDL_FAMILY, function(s) source %in% s, logical(1))]
  if (length(hit)) hit else ""
}

# Month index (year * 12 + month - 1) and back to the first day of that month.
.edl_mi <- function(d) { p <- as.POSIXlt(d); (p$year + 1900) * 12 + p$mon }
.edl_first <- function(i) as.Date(ISOdate(i %/% 12, i %% 12 + 1, 1, tz = "UTC"))
.edl_dom <- function(d) as.POSIXlt(d)$mday
.edl_is_month_end <- function(d) .edl_dom(d + 1) == 1

.edl_freq_word <- function(f) {
  a <- c(D = "daily", B = "daily", W = "weekly", M = "monthly", Q = "quarterly", S = "half-yearly",
         H = "half-yearly", A = "annual", Y = "annual")
  f <- trimws(f)
  w <- if (toupper(f) %in% names(a)) a[[toupper(f)]] else tolower(f)
  if (!w %in% c("daily", "weekly", names(.EDL_MONTHS))) stop("econdatalibrary: unknown frequency '", f, "'")
  w
}

.edl_has_run <- function(gaps, unit) {
  r <- rle(gaps)
  any(r$lengths >= 3 & r$values > unit)
}

# -> list(frequency, stamp, basis, reason), each as long as d (sorted, distinct dates)
.edl_classify <- function(d, family, known) {
  n <- length(d)
  res <- list(frequency = rep(NA_character_, n), stamp = rep(NA_character_, n),
              basis = rep(NA_character_, n), reason = rep("", n))
  put <- function(at, freq, stamp, basis, reason) {
    res$frequency[at] <<- freq; res$stamp[at] <<- stamp; res$basis[at] <<- basis; res$reason[at] <<- reason
    res
  }
  no <- NA_character_
  all <- rep(TRUE, n)
  basis <- if (nzchar(known) || nzchar(family)) "declared" else "dates"
  from <- if (nzchar(known)) basis else "dates"
  gaps <- as.numeric(diff(d))
  m <- length(gaps)
  if (known == "daily" || (!nzchar(known) && m >= 5 && sort(gaps)[m %/% 2 + 1] == 1 &&
                             sum(gaps <= 5) >= 0.9 * m)) {
    if (!nzchar(known) && .edl_has_run(ifelse(gaps >= 7, 7, 1), 1)) return(put(all, no, no, no, "mixed_frequency"))
    return(put(all, "daily", "date", from, ""))
  }
  if (known == "weekly" || (!nzchar(known) && m >= 3 && min(gaps) == 7 && all(gaps %% 7 == 0) &&
                              sum(gaps == 7) >= 3)) {
    if (any(gaps %% 7 != 0)) return(put(all, no, no, no, "frequency_conflict"))
    day <- as.POSIXlt(d[1])$wday                                       # 0 = Sunday
    if (family %in% c("year_end_sub_start", "start", "shared_year_end") && day == 1)
      return(put(all, "weekly", "start", "declared", ""))
    if (family == "end" && day == 0) return(put(all, "weekly", "end", "declared", ""))
    return(put(all, "weekly", no, from, "week_first_day_not_known"))
  }
  rest <- all
  if (family %in% c("year_end_sub_start", "shared_year_end")) {
    p <- as.POSIXlt(d)
    yr <- p$mon == 11 & p$mday == 31
    rest <- !yr
    if (any(yr) && nzchar(known) && known != "annual") return(put(all, no, no, no, "frequency_conflict"))
    if (family == "shared_year_end") put(yr, "annual", no, "declared", "school_year_has_the_same_date")
    else if (sum(yr) >= 2 && min(diff(p$year[yr])) > 1) put(yr, "annual", no, "declared", "years_with_gaps")
    else put(yr, "annual", "end", "declared", "")
    if (!any(rest)) return(res)
  }
  r <- d[rest]
  if (all(.edl_dom(r) == 1)) stamp <- "start"
  else if (all(.edl_is_month_end(r))) stamp <- "end"
  else return(put(rest, no, no, no, if (nzchar(known)) "frequency_conflict" else if (n < 5) "too_few_dates" else
    "irregular"))
  ends_year <- family %in% c("year_end_sub_start", "shared_year_end")
  bad <- "date_does_not_fit_the_declared_rule"
  if ((family == "end" && stamp == "start") || (nzchar(family) && family != "end" && stamp == "end") ||
      (known == "annual" && ends_year)) return(put(rest, no, no, no, bad))
  i <- .edl_mi(r)
  if (nzchar(known)) u <- .EDL_MONTHS[[known]] else {
    if (length(i) < 3) return(put(rest, no, no, no, "too_few_dates"))
    g <- diff(i)
    u <- min(g)
    if (!u %in% .EDL_MONTHS) return(put(rest, no, no, no, sprintf("step_of_%d_months", as.integer(u))))
    if (sum(g == u) < (if (u == 12) 2 else 3)) return(put(rest, no, no, no, "too_few_dates"))
    if (.edl_has_run(g, u)) return(put(rest, no, no, no, "mixed_frequency"))
  }
  if (any((i - i[1]) %% u != 0))
    return(put(rest, no, no, no, if (nzchar(known)) "frequency_conflict" else "irregular"))
  if ((if (stamp == "start") i[1] else i[1] + 1 - u) %% u != 0)
    return(put(rest, no, no, no, "not_a_calendar_period"))
  freq <- names(.EDL_MONTHS)[match(u, .EDL_MONTHS)]
  if (freq == "annual" && ends_year) return(put(rest, no, no, no, bad))
  put(rest, freq, stamp, basis, "")
}

# First and last day of the period of each date; NA where the label does not fit the stamp.
.edl_span <- function(d, freq, stamp) {
  if (freq == "daily") return(list(d, d))
  if (freq == "weekly") {
    first <- switch(stamp, start = d, end = d - 6, within = d - (as.POSIXlt(d)$wday + 6) %% 7)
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

#' Add standard time columns to a tidy data frame.
#'
#' `obs_date` is the first day of the period in some sources and the last day in others. This function adds the
#' first and last day of the period. `obs_date` and `value` do not change. A period that is not known stays NA
#' and `time_reason` says why.
#'
#' @param df A data frame with `series_id` and `obs_date`, as `edl_series()` returns it.
#' @param rules Named list: name = a series id or a source, value = c(frequency, stamp). Stamp is "start"
#'   (obs_date is the first day), "end" (the last day) or "within" (the calendar period that contains obs_date).
#' @param frequencies Named character vector: series id -> A, S, Q, M, W or D, when you know it.
#' @param as_of The day that `future` is measured against.
#' @param catalog_id The id you downloaded, such as "cbs_nl:85071NED". Pass it: in many tables the rows carry only
#'   the key inside the table, and then neither the source nor a table with known wrong dates can be seen.
#' @return `df` with period_start, period_end, frequency, time_stamp, time_basis ("declared", "user" or "dates"),
#'   time_reason and future.
#' @export
edl_time_standard <- function(df, rules = list(), frequencies = character(0), as_of = Sys.Date(), catalog_id = "") {
  stopifnot(is.data.frame(df), all(c("series_id", "obs_date") %in% names(df)))
  new <- c("period_start", "period_end", "frequency", "time_stamp", "time_basis", "time_reason", "future")
  if (any(new %in% names(df))) stop("econdatalibrary: the frame already has time columns")
  n <- nrow(df)
  id <- as.character(df$series_id)
  text <- if (inherits(df$obs_date, "Date")) df$obs_date else substr(as.character(df$obs_date), 1, 10)
  day <- if (inherits(text, "Date")) text else as.Date(text, format = "%Y-%m-%d", optional = TRUE)
  first <- last <- rep(as.Date(NA), n)
  freq <- stamp <- basis <- rep(NA_character_, n)
  reason <- rep("", n)
  reason[is.na(day)] <- ifelse(is.na(text[is.na(day)]), "no_date", "unreadable_date")
  code <- !is.na(day) & as.POSIXlt(day)$year + 1900 >= 2200
  reason[code] <- "not_a_real_year"
  use <- !is.na(day) & !code
  july <- format(day, "%m-%d") %in% "07-31"
  known_sources <- c(unlist(.EDL_FAMILY), names(.EDL_WRONG))
  for (s in unique(id)) {
    at <- which(id == s & use)
    if (!length(at)) next
    first_part <- sub(":.*$", "", s)
    src <- if ("source" %in% names(df)) as.character(df$source[at[1]]) else
      if (nzchar(catalog_id)) sub(":.*$", "", catalog_id) else if (first_part %in% known_sources) first_part else ""
    # A stored date that is known to be wrong is not a period. This comes before every rule.
    wrong <- .edl_known_wrong(src, s, catalog_id)
    axes <- .edl_key_axes(s)
    why <- rep("", length(at))
    if (length(axes$years)) why[!(as.POSIXlt(day[at])$year + 1900) %in% axes$years] <-
      "no_valid_period_other_year_in_the_key"
    if (wrong == "table?") why[july[at]] <- "no_valid_period_table_not_named"
    if (wrong == "07-31") why[july[at]] <- "no_valid_period_known_wrong_date"
    if (wrong == "all") why[] <- "no_valid_period_known_wrong_date"
    reason[at] <- why
    use[at[nzchar(why)]] <- FALSE
    at <- at[!nzchar(why)]
    if (!length(at)) next
    d <- sort(unique(day[at]))
    rule <- NULL
    for (r in c(s, if (nzchar(catalog_id)) catalog_id, if (nzchar(src)) src else first_part))
      if (is.null(rule)) rule <- rules[[r]]
    known <- if (s %in% names(frequencies)) .edl_freq_word(frequencies[[s]]) else ""
    k <- length(d)
    blank <- function(why) list(frequency = rep(NA_character_, k), stamp = rep(NA_character_, k),
                                basis = rep(NA_character_, k), reason = rep(why, k))
    if (!is.null(rule)) {
      if (length(rule) != 2 || !rule[[2]] %in% c("start", "end", "within"))
        stop("econdatalibrary: a rule is c(frequency, stamp) with stamp start, end or within")
      cl <- list(frequency = rep(.edl_freq_word(rule[[1]]), k), stamp = rep(rule[[2]], k),
                 basis = rep("user", k), reason = rep("", k))
    } else if (k != length(at)) cl <- blank("same_date_more_than_once")
    else if (grepl("|SPAN=", s, fixed = TRUE)) cl <- blank("average_over_several_years")
    else cl <- .edl_classify(d, .edl_family(src), known)
    longer <- switch(axes$part, month = c("quarterly", "half-yearly", "annual"), quarter = c("half-yearly", "annual"),
                     character(0))
    p <- cl$frequency %in% longer
    cl$frequency[p] <- cl$stamp[p] <- cl$basis[p] <- NA
    cl$reason[p] <- "no_valid_period_part_of_the_year_in_the_key"
    j <- match(day[at], d)
    freq[at] <- cl$frequency[j]; stamp[at] <- cl$stamp[j]; basis[at] <- cl$basis[j]; reason[at] <- cl$reason[j]
    for (f in unique(stats::na.omit(freq[at]))) for (p in unique(stats::na.omit(stamp[at]))) {
      a <- at[!is.na(freq[at]) & freq[at] == f & !is.na(stamp[at]) & stamp[at] == p]
      if (!length(a)) next
      sp <- .edl_span(day[a], f, p)
      first[a] <- sp[[1]]; last[a] <- sp[[2]]
      b <- a[is.na(first[a])]
      freq[b] <- stamp[b] <- basis[b] <- NA
      reason[b] <- "date_does_not_fit_the_stated_rule"
    }
  }
  df$period_start <- first; df$period_end <- last; df$frequency <- freq; df$time_stamp <- stamp
  df$time_basis <- basis; df$time_reason <- reason
  df$future <- ifelse(use, ifelse(is.na(first), day, first) > as.numeric(as_of), NA)
  df
}

#' Join series on the period, not on equal dates.
#'
#' An annual series stored as 1 January and one stored as 31 December meet in the same row. The function stops
#' when a period is not known, when frequencies differ and `frequency` does not choose one, when two series use
#' different calendars, or when a series has two values for one period. Nothing is filled or averaged.
#'
#' @param df A tidy data frame with `value`; time columns are added when absent.
#' @param frequency Keep only this frequency.
#' @param basis Which answers to accept; add "dates" to accept periods read from the dates alone.
#' @param on_unknown "raise", or "drop" (with a warning) to leave out rows with no accepted period.
#' @param ... Passed to [edl_time_standard()].
#' @return A data frame: period_start, period_end, frequency and one column per series.
#' @export
edl_join_periods <- function(df, frequency = NULL, basis = c("declared", "user"),
                             on_unknown = c("raise", "drop"), ...) {
  on_unknown <- match.arg(on_unknown)
  stopifnot("value" %in% names(df), all(basis %in% c("declared", "user", "dates")))
  if (!"period_start" %in% names(df)) df <- edl_time_standard(df, ...)
  ok <- !is.na(df$period_start) & df$time_basis %in% basis
  if (any(!ok)) {
    why <- ifelse(nzchar(df$time_reason[!ok]), df$time_reason[!ok], "period_read_from_dates_only")
    msg <- paste("econdatalibrary: rows with no accepted period:",
                 paste(utils::head(unique(paste0(df$series_id[!ok], ": ", why)), 5), collapse = "; "))
    if (on_unknown == "raise") stop(msg)
    warning(msg)
  }
  df <- df[ok, , drop = FALSE]
  if (!is.null(frequency)) df <- df[df$frequency == .edl_freq_word(frequency), , drop = FALSE]
  f <- unique(df$frequency)
  if (length(f) > 1) stop("econdatalibrary: the series have different frequencies (", paste(sort(f), collapse = ", "),
                          "); choose one with frequency=")
  if (length(f) == 1 && f != "daily") {
    phase <- if (f == "weekly") as.POSIXlt(df$period_start)$wday else .edl_mi(df$period_start) %% .EDL_MONTHS[[f]]
    if (length(unique(phase)) > 1) stop("econdatalibrary: the series use different calendars")
  }
  if (anyDuplicated(df[c("series_id", "period_start")]))
    stop("econdatalibrary: a series has two values for one period")
  keys <- unique(df[c("period_start", "period_end", "frequency")])
  keys <- keys[order(keys$period_start), , drop = FALSE]
  for (s in unique(as.character(df$series_id))) {
    x <- df[df$series_id == s, , drop = FALSE]
    keys[[s]] <- x$value[match(keys$period_start, x$period_start)]
  }
  rownames(keys) <- NULL
  keys
}
