# Meta --------------------------------------------------------------------

## Title:         Payer-Side Negotiated Rates
## Author:        Ian McCarthy
## Date Created:  2026-12-01
## Description:   Brings the insurer side of the price data into the panel. The
##                payers publish Transparency-in-Coverage files listing what
##                they pay each provider group; `mrf_payer/` in
##                _data-pull/scraper-bot collects and consolidates them, and
##                helpers/payer_normalize.py re-stores them as queryable
##                integer-keyed parquet tables. This script reads those,
##                keeps our target codes for hospitals in the panel, and
##                summarizes them the way 3-oria.R and 4-mrf.R summarize the
##                hospital-posted files, so pyr_* sits beside oria_* and mrf_*.
##
##                The two sides meet on NPI. A payer price points at a provider
##                group, `members` maps a group to its NPIs, and hc-atlas maps
##                NPI to CCN. 2,642 of the 2,765 panel hospitals that carry an
##                NPI appear in at least one payer.
##
##                One rate per payer per code per hospital. A hospital's NPI
##                sits in many of a payer's provider groups, so the raw tables
##                hold hundreds of rate rows per hospital-code; those are group
##                structure, not distinct prices. Collapsing within payer first
##                makes the unit what a hospital's own file gives, one
##                negotiated rate per payer per code.
##
##                `pyr_mcare_ratio` is comparable to the other two sources,
##                since all three divide by the same IPPS payment.
##                `pyr_std_index` is not: each source normalizes to a reference
##                basket built from its own rates, as oria_* and mrf_* already
##                do with respect to each other.

payer_extract <- "D:/temp-research-data/payer-mrf/extract"
payer_db      <- "D:/temp-research-data/payer-mrf/db"

# The db is built from the consolidated extract by helpers/payer_normalize.py,
# run once after each quarterly pull (hours per payer; it skips payers already
# done). It is not called from here, so a payer the pull brought in but the
# normalizer has not yet written is reported rather than silently absent.
payer_months <- tibble(
  file = list.files(payer_db, pattern = "_groups\\.parquet$")
) %>%
  mutate(stem = str_remove(file, "_groups\\.parquet$"),
         payer = str_remove(stem, "_\\d{4}-\\d{2}$"),
         month = str_extract(stem, "\\d{4}-\\d{2}$"))

extracted <- list.files(payer_extract)
missing   <- setdiff(extracted, payer_months$payer)
message("Payer-months in db: ", paste(payer_months$stem, collapse = ", "))
if (length(missing) > 0)
  message("Extracted but not in db (run helpers/payer_normalize.py): ",
          paste(missing, collapse = ", "))

# Rates for panel hospitals -------------------------------------------------
# DuckDB does the join and the collapse; only the per-payer medians come back
# into R. The crosswalk is read straight from hc-atlas rather than through a
# local copy so a crosswalk refresh carries over without a rebuild here.

con <- dbConnect(duckdb())
dbExecute(con, "SET threads=4")
dbExecute(con, "SET memory_limit='10GB'")
dbExecute(con, "SET temp_directory='D:/temp-research-data/payer-mrf/duckdb-tmp/consume'")

dbExecute(con, "
  CREATE VIEW xw AS
  SELECT DISTINCT TRY_CAST(npi AS BIGINT) AS npi, ccn
  FROM read_csv_auto('../hc-atlas/data/output/npi-ccn-crosswalk-enriched.csv',
                     ignore_errors = true)
  WHERE ccn IS NOT NULL")

code_sql <- paste0("('", paste(target_codes$code, collapse = "','"), "')")

payer_rates <- map_dfr(seq_len(nrow(payer_months)), function(i) {
  stem <- payer_months$stem[i]
  message("  ", stem)
  dbGetQuery(con, paste0("
    SELECT x.ccn,
           '", payer_months$payer[i], "' AS payer,
           p.billing_code AS code,
           CASE WHEN p.billing_code_type = 'MS-DRG' THEN 'MS-DRG' ELSE 'CPT/HCPCS' END AS code_type,
           CASE WHEN p.negotiated_type IN ('fee schedule','negotiated','derived') THEN 'case rate'
                WHEN p.negotiated_type = 'per diem' THEN 'per diem'
                ELSE 'percent of charges' END AS methodology_normalized,
           MEDIAN(p.negotiated_rate) AS standard_charge,
           COUNT(*) AS n_group_rates
    FROM read_parquet('", payer_db, "/", stem, "_prices/*.parquet') p
    JOIN read_parquet('", payer_db, "/", stem, "_members.parquet') m USING (group_id)
    JOIN xw x ON x.npi = m.npi
    WHERE p.billing_code IN ", code_sql, "
      AND p.negotiated_rate IS NOT NULL
    GROUP BY 1,2,3,4,5"))
})

dbDisconnect(con, shutdown = TRUE)

# The helper's filters are written against a hospital-posted file, where a row
# names the insurer the hospital negotiated with and `payer_type` separates
# commercial lines from Medicaid and Medicare Advantage. Here the file is the
# insurer's own and the administered sources are already out of scope upstream,
# so every row is a commercial negotiated rate and `payer` is the publisher.
# `payer_category` has to speak the vocabulary commercial_cats uses, since the
# summary filters on it. Meritain is Aetna's administrator arm and Anthem and
# Blue Shield are Blue plans, so each maps to its parent label.
payer_rates <- payer_rates %>%
  left_join(payer_months %>% select(payer, month), by = "payer") %>%
  mutate(rate_category = "negotiated",
         payer_type = "Commercial",
         payer_category = recode(payer,
                                 "aetna-fully-insured" = "Aetna",
                                 "meritain"            = "Aetna",
                                 "anthem"              = "BCBS",
                                 "blue-shield-ca"      = "BCBS",
                                 "cigna"               = "Cigna",
                                 "united-healthcare"   = "UHC",
                                 .default = "Other"),
         # One date per quarterly round, the latest month pulled. The payers
         # land in different months of the same round, and keying each on its
         # own month would split a hospital's basket across rows.
         price_date = ymd(paste0(max(payer_months$month), "-01"))) %>%
  select(-month)

write_csv(payer_rates, "data/output/payer-hospital-rates.csv")
# Every CCN in the crosswalk that a payer prices, which is wider than hospitals:
# SNFs and home health agencies carry CCNs too. The hospital panel takes the
# rows that match its spine, and the DRG basket is only ever met by hospitals.
message("Wrote data/output/payer-hospital-rates.csv: ",
        format(nrow(payer_rates), big.mark = ","), " ccn x payer x code rates, ",
        n_distinct(payer_rates$ccn), " CCNs")

# Keyed on ccn and date like the hospital side, so each quarterly pull adds a
# row rather than overwriting the last one and the panel joins on year.
payer_summary <- summarize_hospital_rates(payer_rates, prefix = "pyr",
                                          keys = c("ccn", "price_date"),
                                          date_col = "price_date")

write_csv(payer_summary, "data/output/payer-hospital-summary.csv")
message("Wrote data/output/payer-hospital-summary.csv: ",
        nrow(payer_summary), " CCNs, ",
        sum(!is.na(payer_summary$pyr_mcare_ratio)), " with a basket price")
