# Meta --------------------------------------------------------------------

## Title:         Hospital Price Panel Assembly
## Author:        Ian McCarthy
## Date Created:  2026-03-09
## Description:   Assembles the final hospital-year panel by joining HCRIS
##                (spine), RAND prices, and Oria MRF summaries on CCN.

# 1. Read HCRIS spine --------------------------------------------------------

panel <- read_csv("data/output/hcris-panel.csv", show_col_types = FALSE) %>%
  mutate(ccn = as.character(ccn))
message("HCRIS spine: ", format(nrow(panel), big.mark = ","), " rows, ",
        n_distinct(panel$ccn), " hospitals")

# 2. Join RAND prices --------------------------------------------------------

rand <- read_csv("data/output/rand-hospitals.csv", show_col_types = FALSE) %>%
  mutate(ccn = as.character(ccn))

round_years <- tribble(
  ~round, ~year,
  2, 2015, 2, 2016, 2, 2017,
  3, 2016, 3, 2017, 3, 2018,
  4, 2018, 4, 2019, 4, 2020,
  5, 2020, 5, 2021, 5, 2022
)

rand_annual <- rand %>%
  select(ccn, round, rp_op, rp_ip, rp_combined) %>%
  inner_join(round_years, by = "round", relationship = "many-to-many") %>%
  group_by(ccn, year) %>%
  summarize(
    rand_rp_op = mean(rp_op, na.rm = TRUE),
    rand_rp_ip = mean(rp_ip, na.rm = TRUE),
    rand_rp_combined = mean(rp_combined, na.rm = TRUE),
    rand_n_rounds = n(),
    .groups = "drop"
  )

panel <- panel %>%
  left_join(rand_annual, by = c("ccn", "year"))

n_rand <- sum(!is.na(panel$rand_rp_combined))
message("RAND joined: ", format(n_rand, big.mark = ","), " rows with RAND data")

# 3. Join Oria summary -------------------------------------------------------

oria <- read_csv("data/output/oria-hospital-summary.csv", show_col_types = FALSE) %>%
  mutate(ccn = as.character(ccn), year = year(price_date))

# Dated on the hospital's own last_updated_on, the same key as the own archive,
# so it joins on year. It used to attach to every year, which put a rate posted
# in 2025 into 2010 and made the column look like a hospital-year series when it
# was one cross-section repeated 16 times.
oria_annual <- oria %>%
  group_by(ccn, year) %>%
  slice_max(price_date, n = 1, with_ties = FALSE) %>%
  ungroup()

# Same carry-in as the own archive below. The spine has 5,911 rows in 2024 and
# 56 in 2025 because cost reports lag by a couple of years, while most Oria
# postings are dated 2025, so an inner join on the spine would drop two thirds
# of them and look like dating cost the coverage.
panel <- panel %>%
  bind_rows(oria_annual %>%
              select(ccn, year) %>%
              anti_join(panel, by = c("ccn", "year"))) %>%
  left_join(oria_annual, by = c("ccn", "year"))

n_oria <- sum(!is.na(panel$oria_median_rate))
message("Oria joined: ", format(n_oria, big.mark = ","), " rows with Oria data (",
        n_distinct(panel$ccn[!is.na(panel$oria_median_rate)]), " hospitals, ",
        min(oria_annual$year), "-", max(oria_annual$year), ")")

# 4. Join own-archive MRF summary --------------------------------------------
# Same construction as the Oria columns (see code/helpers/summarize.R), built
# from our own capture of the hospital postings rather than Trilliant's. Unlike
# Oria this one is dated, so it joins on year instead of attaching to all of
# them. The date is the hospital's own last_updated_on where it gave one.

mrf <- read_csv("data/output/mrf-hospital-summary.csv", show_col_types = FALSE) %>%
  mutate(ccn = as.character(ccn), year = year(price_date))

# A hospital can post more than once inside a year. Keep the last version of the
# year, which is the price in force at year end, rather than averaging versions
# that were never in force at the same time.
mrf_annual <- mrf %>%
  group_by(ccn, year) %>%
  slice_max(price_date, n = 1, with_ties = FALSE) %>%
  ungroup()

# Postings run past the last cost-report year, so an inner join on the spine
# would silently drop the most recent prices in the archive. Carry those
# hospital-years in with the HCRIS columns empty.
panel <- panel %>%
  bind_rows(mrf_annual %>%
              select(ccn, year) %>%
              anti_join(panel, by = c("ccn", "year"))) %>%
  left_join(mrf_annual, by = c("ccn", "year"))

n_mrf <- sum(!is.na(panel$mrf_median_rate))
message("MRF joined: ", format(n_mrf, big.mark = ","), " rows with own-archive data (",
        n_distinct(panel$ccn[!is.na(panel$mrf_median_rate)]), " hospitals, ",
        min(mrf_annual$year), "-", max(mrf_annual$year), ")")
message("  Hospitals with the same basket priced in 2 or more years: ",
        mrf_annual %>% filter(!is.na(mrf_std_price)) %>% count(ccn) %>%
          filter(n >= 2) %>% nrow())

# 4b. Join DoltHub summary ---------------------------------------------------
# 2021 and 2022, the years before the own archive starts (6-dolthub.R). 2021
# carries outpatient codes only, so its dlt_ basket columns are empty.

dlt_annual <- read_csv("data/output/dolthub-hospital-summary.csv", show_col_types = FALSE) %>%
  mutate(ccn = as.character(ccn), year = year(price_date)) %>%
  group_by(ccn, year) %>%
  slice_max(price_date, n = 1, with_ties = FALSE) %>%
  ungroup()

panel <- panel %>%
  bind_rows(dlt_annual %>%
              select(ccn, year) %>%
              anti_join(panel, by = c("ccn", "year"))) %>%
  left_join(dlt_annual, by = c("ccn", "year"))

message("DoltHub joined: ", format(sum(!is.na(panel$dlt_median_rate)), big.mark = ","),
        " rows (", n_distinct(panel$ccn[!is.na(panel$dlt_median_rate)]), " hospitals, ",
        sum(!is.na(panel$dlt_mcare_ratio)), " with a basket price)")

# 3b. Payer-side rates ------------------------------------------------------
# The insurers' own Transparency-in-Coverage files, keyed to our hospitals
# through the NPI crosswalk by 5-payer.R. One row per hospital per pull month;
# the pull is quarterly, so a year may hold several and the last one stands,
# as for the own archive above.

pyr <- read_csv("data/output/payer-hospital-summary.csv", show_col_types = FALSE) %>%
  mutate(ccn = as.character(ccn), year = year(price_date))

# The payers price every CCN in the crosswalk, and most CCNs are not hospitals
# (SNFs and home health agencies carry them too). Keep the hospitals this panel
# already knows, so a 2026 payer row still comes in for a hospital on the spine
# while a nursing home does not.
pyr_annual <- pyr %>%
  filter(ccn %in% panel$ccn) %>%
  group_by(ccn, year) %>%
  slice_max(price_date, n = 1, with_ties = FALSE) %>%
  ungroup() %>%
  select(-price_date)

panel <- panel %>%
  bind_rows(pyr_annual %>%
              select(ccn, year) %>%
              anti_join(panel, by = c("ccn", "year"))) %>%
  left_join(pyr_annual, by = c("ccn", "year"))

message("Payer joined: ", format(sum(!is.na(panel$pyr_median_rate)), big.mark = ","),
        " rows with insurer-side data (",
        n_distinct(panel$ccn[!is.na(panel$pyr_median_rate)]), " CCNs, ",
        sum(!is.na(panel$pyr_mcare_ratio)), " with a basket price)")

# 4. Summary and write -------------------------------------------------------

message("\nFinal panel: ", format(nrow(panel), big.mark = ","), " rows, ",
        n_distinct(panel$ccn), " hospitals, ",
        min(panel$year), "-", max(panel$year))
message("  With HCRIS price: ", format(sum(!is.na(panel$hcris_price)), big.mark = ","))
message("  With RAND price:  ", format(sum(!is.na(panel$rand_rp_combined)), big.mark = ","))
message("  With Oria rates:  ", format(sum(!is.na(panel$oria_median_rate)), big.mark = ","))
message("  With MRF rates:   ", format(sum(!is.na(panel$mrf_median_rate)), big.mark = ","))
# The four measures now cover different periods rather than overlapping
# everywhere, which is the point of dating them: RAND runs 2015-2022, HCRIS
# 2010-2024, and both MRF sources 2022 on. A count of rows carrying all of them
# is therefore near zero by construction and says nothing, so report the span of
# each instead.
walk(c("hcris_price", "rand_rp_combined", "dlt_median_rate", "oria_median_rate",
       "mrf_median_rate", "pyr_median_rate"),
     function(v) {
       yr <- panel$year[!is.na(panel[[v]])]
       message("  ", str_pad(v, 18, "right"), format(length(yr), big.mark = ","),
               " rows, ", min(yr), "-", max(yr))
     })

write_csv(panel, "data/output/hospital-price-panel.csv")
message("\nWrote data/output/hospital-price-panel.csv")
