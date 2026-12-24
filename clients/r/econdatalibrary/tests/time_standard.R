# Rscript --vanilla clients/r/econdatalibrary/tests/time_standard.R      (from the root of the repository)
# The R client must give the hand-written answers of tests/fixtures/time_standard_cases.tsv, as the Python client must.
source("clients/r/econdatalibrary/R/client.R")
source("clients/r/econdatalibrary/R/known_wrong_dates.R")
source("clients/r/econdatalibrary/R/time_standard.R")
NOW <- as.Date("2026-12-23")

lines <- readLines("tests/fixtures/time_standard_cases.tsv", encoding = "UTF-8")
lines <- strsplit(paste0(lines[!startsWith(lines, "#")], "\t."), "\t", fixed = TRUE)
cases <- as.data.frame(do.call(rbind, lines[-1]), stringsAsFactors = FALSE)
names(cases) <- lines[[1]]
stopifnot(nrow(cases) > 80, !anyDuplicated(cases$case), nchar(names(cases)) > 0)

dates_of <- function(text) unlist(lapply(strsplit(text, " ", fixed = TRUE)[[1]], function(x) {
  if (!grepl("/", x, fixed = TRUE)) return(if (x == "~") NA_character_ else x)
  p <- strsplit(x, "/", fixed = TRUE)[[1]]
  n <- as.integer(sub("[a-z]$", "", p[2])); unit <- sub("^[0-9]+", "", p[2])
  d <- as.Date(p[1]); k <- seq_len(n) - 1
  if (unit %in% c("d", "w")) return(format(d + k * c(d = 1, w = 7)[[unit]]))
  i <- .edl_mi(d) + k * c(m = 1, q = 3, h = 6, y = 12)[[unit]]
  out <- if (.edl_is_month_end(d)) .edl_first(i + 1) - 1 else .edl_first(i) + .edl_dom(d) - 1
  p <- as.POSIXlt(out)
  sprintf("%04d-%02d-%02d", p$year + 1900L, p$mon + 1L, p$mday)
}))
named <- function(text, value) {
  if (!nzchar(text)) return(NULL)
  x <- strsplit(text, " ", fixed = TRUE)[[1]]
  stats::setNames(lapply(sub("^.*=", "", x), value), sub("=[^=]*$", "", x))
}
show <- function(x) { x <- as.character(x); x[is.na(x) | !nzchar(x)] <- "-"; paste(unique(x), collapse = "|") }
day <- function(x) if (all(is.na(x))) "-" else { p <- as.POSIXlt(x[!is.na(x)][1]); sprintf("%04d-%02d-%02d", p$year + 1900L, p$mon + 1L, p$mday) }

failed <- 0
for (i in seq_len(nrow(cases))) {
  k <- cases[i, ]
  f <- data.frame(series_id = k$series_id, source = if (k$source == "-") NA_character_ else k$source,
                  obs_date = dates_of(k$dates), stringsAsFactors = FALSE)
  t <- suppressWarnings(edl_time_standard(f, rules = as.list(named(k$rule, function(v) strsplit(v, ",")[[1]])),
                                          frequencies = unlist(named(k$known, identity)), as_of = NOW,
                                          catalog_id = if (nzchar(k$catalog_id)) k$catalog_id))
  got <- c(show(t$frequency), show(t$time_stamp), show(t$time_basis), show(t$time_reason), day(t$period_start),
           day(rev(t$period_end)), sum(!is.na(t$period_start)))
  want <- unlist(k[c("frequency", "stamp", "basis", "reason", "start", "end", "n")])
  if (!all(got == want)) {
    failed <- failed + 1
    cat("CASE", k$case, "\n  want", want, "\n  got ", got, "\n")
  }
  stopifnot(identical(t[names(f)], f), all(is.na(t$period_start) == (nzchar(t$time_reason))))
}
if (failed) stop(failed, " cases differ")

f <- function(id, d, ...) data.frame(series_id = id, ..., obs_date = as.Date(d), value = as.numeric(seq_along(d)))
refuses <- function(expr, text) {
  m <- tryCatch({ suppressWarnings(expr); "no error" }, error = conditionMessage)
  if (!grepl(text, m, fixed = TRUE)) stop("expected '", text, "', got '", m, "'")
}
warns <- function(expr, text) {
  w <- character(0)
  v <- withCallingHandlers(expr, warning = function(e) { w <<- c(w, conditionMessage(e)); invokeRestart("muffleWarning") })
  if (!any(grepl(text, w, fixed = TRUE))) stop("expected the warning '", text, "', got '", paste(w, collapse = "; "), "'")
  v
}
silent <- function(expr) withCallingHandlers(expr, warning = function(e) stop("unexpected warning: ", conditionMessage(e)))
y <- function(a, b, md = "-12-31") paste0(a:b, md)

# INSEE writes B for two-monthly; in other code lists B is a business day. It never becomes daily.
b2 <- f("001586917", sprintf("%d-%02d-01", rep(2020:2021, each = 6), rep(seq(1, 11, 2), 2)), source = "insee_bdm")
for (said in c("B", "b", "two-monthly", "Two-Monthly", "bimonthly")) {
  text <- if (toupper(said) == "B") "two-monthly" else "unknown frequency"
  refuses(edl_time_standard(b2, frequencies = c(`001586917` = said), as_of = NOW), text)
  refuses(edl_time_standard(b2, rules = list(`001586917` = c(said, "start")), as_of = NOW), text)
}
stopifnot(all(is.na(suppressWarnings(edl_time_standard(b2, as_of = NOW))$frequency)))

# The case the owner asked for: one year stored on 1 January and on 31 December.
a <- f("ilostat:X_A:DEU", y(2018, 2020, "-01-01")); b <- f("EXR.A.USD", y(2019, 2021), source = "ecb")
a$source <- "ilostat"; both <- rbind(a, b[names(a)])
j <- silent(edl_join_periods(both, as_of = NOW))
stopifnot(nrow(j) == 4, names(j) == c("period_start", "period_end", "frequency", "future", "not_ended", "ilostat:X_A:DEU",
                                      "ecb:EXR.A.USD"),
          j[[6]][2] == 2, j[[7]][2] == 1, is.na(j[[6]][4]), !any(j$future), !any(j$not_ended))
# Inferred periods: a warning, and the join refuses them.
u <- f("nosuch:Z", y(2018, 2021), source = "nosuch")
warns(edl_time_standard(u), "1 series was read from the gaps")
refuses(edl_join_periods(rbind(a, u[names(a)])), "basis_inferred_not_accepted (4 rows)")
stopifnot(nrow(suppressWarnings(edl_join_periods(rbind(a, u[names(a)]), basis = c("declared", "inferred")))) == 4)
d <- warns(edl_join_periods(rbind(a, u[names(a)]), on_unknown = "drop"), "nosuch:Z")
stopifnot(attr(d, "edl_time_dropped")$series == "nosuch:Z", attr(d, "edl_time_dropped")$rows == 4)
# The error shows a rule to copy, and the rule works as it stands.
told <- function(...) {
  m <- tryCatch({ suppressWarnings(edl_join_periods(...)); "no error" }, error = conditionMessage)
  if (grepl("say it: rules = ", m, fixed = TRUE)) sub("\n.*$", "", sub("^.*say it: rules = ", "", m)) else m
}
imf <- f("ER:USA.A", y(2010, 2020), source = "imf_er_direct"); line <- told(imf)
stopifnot(line == 'list("imf_er_direct" = c("annual", "end"))',
          nrow(edl_join_periods(imf, rules = eval(parse(text = line)))) == 11,
          told(f("FAO_QA:1", y(2010, 2020, "-01-01"), source = "fao_qa")) == 'list("fao_qa" = c("annual", "start"))',
          told(rbind(imf, f("ER:USA.Q", c("2019-03-31", "2019-06-30"), source = "imf_er_direct"))) ==
            'list("imf_er_direct:ER:USA.A" = c("annual", "end"))',
          told(f("freq=A:geo=DE", y(2010, 2020), source = "eurostat"),
               catalog_id = c("freq=A:geo=DE" = "eurostat:educ_uoe_enra02")) ==
            'list("eurostat:freq=A:geo=DE" = c("annual", "end"))',
          told(u) == 'list("nosuch:Z" = c("annual", "end"))',
          !grepl("say it", told(f("FAO_PP:1", y(2010, 2020, "-01-01"), source = "fao_pp"))))
# One inner key in two sources stays two series.
two <- rbind(f("A.1", y(2010, 2012), source = "unctad_merchantfleet"), f("A.1", y(2013, 2015), source = "unctad_biotrademerch"))
stopifnot(c("unctad_merchantfleet:A.1", "unctad_biotrademerch:A.1") %in% names(edl_join_periods(two)))
# A series of another frequency is left out with its name.
m <- f("EXR.M.USD", seq(as.Date("2019-01-01"), by = "month", length.out = 24), source = "ecb")
refuses(edl_join_periods(rbind(a, m[names(a)])), "different frequencies")
k <- warns(edl_join_periods(rbind(a, m[names(a)]), frequency = "annual"), "ecb:EXR.M.USD: frequency_is_monthly (24 rows)")
stopifnot(attr(k, "edl_time_dropped")$series == "ecb:EXR.M.USD", !"ecb:EXR.M.USD" %in% names(k))
# Rules: recorded, and refused when they would change nothing.
fy <- f("F", y(2015, 2020, "-06-30"), source = "rba"); r <- list(rba = c("annual", "end"))
stopifnot(attr(edl_join_periods(fy, rules = r), "edl_time_rules")[["rba"]] == "annual, end")
refuses(edl_join_periods(rbind(a, fy[names(a)]), rules = r), "different calendars")
refuses(edl_join_periods(edl_time_standard(fy, rules = r), rules = r), "would change nothing")
refuses(edl_time_standard(fy, rules = list(rba = "annual")), "a rule is c(frequency, stamp)")
refuses(edl_join_periods(f("F", c("2020-06-30", "2020-06-30"), source = "rba"), rules = list(F = c("annual", "end"))), "two values")
# Projections and a period that has not ended.
p <- edl_join_periods(f("EXR.A.USD", y(2025, 2028), source = "ecb"), as_of = NOW)
stopifnot(p$future == c(FALSE, FALSE, TRUE, TRUE), p$not_ended == c(FALSE, TRUE, TRUE, TRUE))
# The id that was asked for: known for the whole frame, and not for a part of it.
g <- f("G=1:c", y(1990, 2000)); attr(g, "edl_request") <- list(id = "cbs_nl:85071NED", rows = nrow(g))
stopifnot(startsWith(edl_time_standard(g)$time_reason, "no_valid_period_known_wrong_date"))
part <- g[1:5, ]; attr(part, "edl_request") <- attr(g, "edl_request")
warns(edl_time_standard(part), "the source of 1 series is not known")
stopifnot(startsWith(suppressWarnings(edl_time_standard(g, catalog_id = c(`G=1:c` = "cbs_nl:85071NED")))$time_reason,
                     "no_valid_period_known"))
# The header of the download says by which date rule the file was made. Without it, or with an older rule, a table of the
# list stays refused.
if (requireNamespace("httr", quietly = TRUE)) {
  csv <- charToRaw(paste0("series_id,obs_date,value\n", paste0("G=1:c,", 2000:2008, "-12-31,1.5", collapse = "\n"), "\n"))
  for (k in list(c("", "no"), c("2026-12-23", "no"), c("junk", "no"), c("2026-12-23b", "yes"), c("2027-01-05", "yes"))) {
    .edl_request <- function(...) structure(class = "response", list(status_code = 200L, content = csv,
      headers = structure(c(list(`content-length` = "1", `content-type` = "text/csv"),
                            if (nzchar(k[1])) list(`x-econdl-date-rule` = k[1])), class = c("insensitive", "list"))))
    r <- suppressWarnings(edl_time_standard(edl_series("cbs_nl:85071NED"), as_of = NOW))$time_reason[1]
    if (!identical(r, if (k[2] == "yes") "" else "no_valid_period_known_wrong_date (list of 2026-12-23b)"))
      stop("a file made by the rule '", k[1], "' gave '", r, "'")
  }
} else cat("httr is not installed: the header test did not run\n")
cat("time_standard.R: all checks passed,", nrow(cases), "cases\n")
