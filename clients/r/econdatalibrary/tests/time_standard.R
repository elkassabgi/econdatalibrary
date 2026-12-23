# Rscript --vanilla clients/r/econdatalibrary/tests/time_standard.R      (from the root of the repository)
# The R client must give the answers of the Python client, row by row, and make the same refusals.
source("clients/r/econdatalibrary/R/time_standard.R")

want <- read.delim("tests/fixtures/time_standard_cases.tsv", colClasses = "character", na.strings = "NA", quote = "")
stopifnot(nrow(want) > 300)
got <- edl_time_standard(want[c("series_id", "obs_date")], as_of = as.Date("2026-12-23"))
for (col in setdiff(names(want), c("series_id", "obs_date"))) {
  a <- as.character(got[[col]]); b <- want[[col]]
  if (col == "time_reason") b[is.na(b)] <- ""
  bad <- which(!((is.na(a) & is.na(b)) | (!is.na(a) & !is.na(b) & a == b)))
  if (length(bad)) stop(col, " differs for ", want$series_id[bad[1]], " ", want$obs_date[bad[1]], ": R ", a[bad[1]],
                        ", Python ", b[bad[1]])
}

f <- function(id, d) data.frame(series_id = id, obs_date = as.Date(d), value = as.numeric(seq_along(d)))
refuses <- function(expr, text) {
  m <- tryCatch({ expr; "no error" }, error = conditionMessage)
  if (!grepl(text, m, fixed = TRUE)) stop("expected '", text, "', got '", m, "'")
}
a <- f("ilostat:X", paste0(2018:2020, "-01-01"))
b <- f("eurostat:Y", paste0(2019:2021, "-12-31"))
j <- edl_join_periods(rbind(a, b))
stopifnot(nrow(j) == 4, j[["ilostat:X"]][2] == 2, j[["eurostat:Y"]][2] == 1, is.na(j[["ilostat:X"]][4]))
u <- f("nosuch:Z", paste0(2018:2021, "-12-31"))
refuses(edl_join_periods(rbind(a, u)), "period_read_from_dates_only")
stopifnot(nrow(edl_join_periods(rbind(a, u), basis = c("declared", "user", "dates"))) == 4)
fy <- f("rba:F", paste0(2018:2021, "-06-30"))
refuses(edl_join_periods(rbind(a, fy), rules = list(rba = c("annual", "end"))), "different calendars")
m <- f("ecb:M", seq(as.Date("2019-01-01"), by = "month", length.out = 24))
refuses(edl_join_periods(rbind(a, m)), "different frequencies")
refuses(edl_join_periods(f("x:X", c("2020-03-01", "2020-09-01")), rules = list(x = c("annual", "within"))), "two values")
cat("time_standard.R: all checks passed,", nrow(want), "rows compared\n")
