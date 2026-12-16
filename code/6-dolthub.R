# Meta --------------------------------------------------------------------

## Title:         DoltHub Hospital Price Transparency, 2021-2022
## Author:        Ian McCarthy
## Date Created:  2026-12-12
## Description:   The years before our own archive starts. DoltHub's volunteer
##                bounties parsed hospital standard-charge files in 2021 (v2,
##                1,400 hospitals keyed on NPI) and 2022 (v3, keyed on CCN). The
##                exports sit unsynced in temp-research-data, read through
##                data/input/dolthub. Same rate schema and summary as 3-oria.R
##                and 4-mrf.R, so dlt_* sits beside oria_* and mrf_*.
##
##                Three things differ from the other sources. 2021 has no
##                MS-DRG codes, so it prices outpatient codes only and has no
##                inpatient basket. Neither year records a rate methodology, so
##                every negotiated dollar rate is treated as a case rate and the
##                85%-of-Medicare floor in the basket is what removes per diems.
##                And many hospitals copied one number to every payer, which is
##                a chargemaster figure rather than a negotiated price.

code_sql <- paste0("('", paste(target_codes$code, collapse = "','"), "')")

# 1. Extract target codes ---------------------------------------------------
# DuckDB filters the 6.9 GB of exports to our 33 codes; only those rows come
# back into R. Pseudo-payer rows (gross, cash, min, max) are rate categories,
# not payers, and are relabeled the way 3-oria.R splits Oria's columns.

if (!file.exists("data/output/dolthub-rates-raw.csv")) {
  con <- dbConnect(duckdb())
  dbExecute(con, "SET threads=8")

  # 2022: a three-digit target code is an MS-DRG when the revenue-code column
  # is empty or carries the MS prefix; anything else is a revenue line that
  # happens to share the number.
  d22 <- dbGetQuery(con, paste0("
    SELECT cms_certification_num AS ccn, payer, code,
           internal_revenue_code AS irc, inpatient_outpatient AS io,
           CAST(price AS DOUBLE) AS standard_charge
    FROM read_parquet('data/input/dolthub/prices-2022.parquet')
    WHERE code IN ", code_sql, " AND price > 0")) %>%
    filter(nchar(code) == 5 |
             is.na(irc) | irc %in% c("NONE", "NA") | str_starts(irc, "MS")) %>%
    mutate(vintage = "2022", npi = NA_character_, caveat = NA_character_,
           mode = NA_character_) %>%
    select(-irc)

  d21 <- dbGetQuery(con, paste0("
    SELECT npi_number AS npi, payer, code, IP_OP AS io, caveat, mode,
           price AS standard_charge
    FROM read_parquet('data/input/dolthub/prices-2021-v2.parquet')
    WHERE code IN ", code_sql, " AND price > 0")) %>%
    mutate(vintage = "2021", ccn = NA_character_)

  hosp21 <- dbGetQuery(con, "
    SELECT npi_number AS npi, publish_date
    FROM read_parquet('data/input/dolthub/hospitals-2021-v2.parquet')")

  dbDisconnect(con, shutdown = TRUE)

  bind_rows(d22, d21) %>%
    left_join(hosp21 %>% distinct(npi, .keep_all = TRUE), by = "npi",
              relationship = "many-to-one") %>%
    write_csv("data/output/dolthub-rates-raw.csv")
}

raw <- read_csv("data/output/dolthub-rates-raw.csv",
                col_types = cols(standard_charge = col_double(),
                                 publish_date = col_datetime(),
                                 .default = col_character()))

# 2. 2021 NPIs to CCN -------------------------------------------------------
# NPIs arrive as "1003139775.0" in places. An NPI that maps to more than one
# CCN is a multi-campus billing number and is left out rather than guessed.

xw <- read_csv("../hc-atlas/data/output/npi-ccn-crosswalk-enriched.csv",
               col_types = cols(.default = col_character())) %>%
  distinct(npi, ccn) %>%
  filter(!is.na(ccn)) %>%
  group_by(npi) %>%
  filter(n() == 1) %>%
  ungroup()

raw <- raw %>%
  mutate(npi = str_remove(npi, "\\.0$")) %>%
  left_join(xw %>% rename(ccn_xw = ccn), by = "npi", relationship = "many-to-one") %>%
  mutate(ccn = coalesce(ccn, ccn_xw)) %>%
  select(-ccn_xw) %>%
  filter(!is.na(ccn))

# 3. Standard schema --------------------------------------------------------
# Dates: 2021 takes the hospital's publish date where DoltHub recorded one and
# January 1, 2021, the rule's effective date, where it did not. 2022 records no
# date at all and is placed at mid-year, which puts it in IPPS FY2022.

wc <- "WORK\\s*COMP|WORKERS|\\bWC\\b|CAREWORKS|ZELIAS"

rates_detail <- raw %>%
  mutate(
    payer_up = toupper(str_trim(payer)),
    mode_up  = toupper(coalesce(mode, "")),
    rate_category = case_when(
      payer_up %in% c("GROSS CHARGE", "GROSS") | mode_up == "GROSS" ~ "gross",
      payer_up %in% c("CASH PRICE", "CASH", "SELF PAY")             ~ "cash",
      payer_up == "MIN"                                             ~ "min",
      payer_up == "MAX"                                             ~ "max",
      payer_up == "UNSPECIFIED"                                     ~ NA_character_,
      TRUE                                                          ~ "negotiated"),
    payer = if_else(rate_category == "negotiated", payer, NA_character_),
    payer_category = if_else(rate_category == "negotiated", classify_payer(payer),
                             NA_character_),
    payer_type = case_when(
      rate_category != "negotiated"          ~ NA_character_,
      str_detect(payer_up, wc)               ~ "Other",
      toupper(coalesce(caveat, "")) == "MEDICARE" ~ "Medicare",
      TRUE                                   ~ mrf_payer_type(payer_category)),
    code_type = if_else(nchar(code) == 3, "MS-DRG", "CPT/HCPCS"),
    setting = case_when(io == "INPATIENT"  ~ "Inpatient",
                        io == "OUTPATIENT" ~ "Outpatient",
                        TRUE               ~ NA_character_),
    methodology_normalized = "case rate",
    plan = NA_character_,
    price_date = case_when(
      vintage == "2022"       ~ as.Date("2022-07-01"),
      !is.na(publish_date)    ~ as.Date(publish_date),
      TRUE                    ~ as.Date("2021-01-01")),
    date_source = if_else(vintage == "2021" & !is.na(publish_date), "posted", "assigned")) %>%
  filter(!is.na(rate_category)) %>%
  left_join(target_codes %>% select(code, code_type, label),
            by = c("code", "code_type"), relationship = "many-to-one") %>%
  select(ccn, vintage, price_date, date_source, code, code_type, label, setting,
         rate_category, standard_charge, payer, plan, payer_category,
         methodology_normalized, payer_type)

# 3b. transparency-in-pricing, 2022-2023 ------------------------------------
# DoltHub's later hospital database, keyed on CCN and dated by the hospital's
# own last update. Exported from the clone to our target codes only, since the
# full rate table is 794M rows. It records a contracting method where the file
# gave one; a negotiated dollar rate without one is taken as a case rate, as
# for the earlier vintages. Professional-fee rows are a physician's charge, not
# the hospital's, and come out.

con <- dbConnect(duckdb())
tip <- dbGetQuery(con, "
  SELECT ccn, CAST(last_updated AS DATE) AS price_date,
         COALESCE(ms_drg, hcpcs_cpt) AS code,
         CASE WHEN ms_drg IS NOT NULL THEN 'MS-DRG' ELSE 'CPT/HCPCS' END AS code_type,
         setting, rate_category, payer_name AS payer, plan_name AS plan,
         standard_charge, contracting_method
  FROM read_parquet('data/input/dolthub/tip-rates-target.parquet')
  WHERE standard_charge > 0 AND last_updated IS NOT NULL
    AND COALESCE(billing_class, '') <> 'professional'")
dbDisconnect(con, shutdown = TRUE)

tip <- tip %>%
  mutate(vintage = "tip",
         date_source = "posted",
         setting = str_to_title(setting),
         payer = if_else(rate_category == "negotiated", payer, NA_character_),
         payer_category = if_else(rate_category == "negotiated", classify_payer(payer),
                                  NA_character_),
         payer_type = case_when(
           rate_category != "negotiated"                   ~ NA_character_,
           str_detect(toupper(coalesce(payer, "")), wc)    ~ "Other",
           TRUE                                            ~ mrf_payer_type(payer_category)),
         methodology_normalized = case_when(
           is.na(contracting_method) ~ "case rate",
           contracting_method == "percent of total billed charge" ~ "percent of charges",
           TRUE ~ contracting_method)) %>%
  left_join(target_codes %>% select(code, code_type, label),
            by = c("code", "code_type"), relationship = "many-to-one") %>%
  select(all_of(names(rates_detail)))

rates_detail <- bind_rows(rates_detail, tip)

# 4. Copied chargemaster rates ----------------------------------------------
# A hospital that lists three or more payers for a code at one identical price
# posted its charge, not negotiated rates. Those negotiated rows come out.

copied <- rates_detail %>%
  filter(rate_category == "negotiated") %>%
  group_by(ccn, price_date, code) %>%
  summarize(copied = n_distinct(payer) >= 3 & n_distinct(standard_charge) == 1,
            .groups = "drop") %>%
  filter(copied)

rates_detail <- rates_detail %>%
  anti_join(copied %>% select(ccn, price_date, code), by = c("ccn", "price_date", "code")) %>%
  bind_rows(rates_detail %>%
              filter(rate_category != "negotiated") %>%
              semi_join(copied, by = c("ccn", "price_date", "code")))

write_csv(rates_detail, "data/output/dolthub-hospital-rates.csv")
message("Wrote data/output/dolthub-hospital-rates.csv: ",
        format(nrow(rates_detail), big.mark = ","), " rows, ",
        n_distinct(rates_detail$ccn), " hospitals; ",
        nrow(copied), " hospital-codes dropped as one price copied to every payer")

# 5. Hospital summary -------------------------------------------------------

dolthub_summary <- summarize_hospital_rates(rates_detail, prefix = "dlt",
                                            keys = c("ccn", "price_date"),
                                            date_col = "price_date")

write_csv(dolthub_summary, "data/output/dolthub-hospital-summary.csv")
message("Wrote data/output/dolthub-hospital-summary.csv: ",
        nrow(dolthub_summary), " hospital-dates, ",
        sum(!is.na(dolthub_summary$dlt_mcare_ratio)), " with a basket price")

# 6. Payer-side snapshot, early 2023 -----------------------------------------
# DoltHub's `hospital-prices-allpayers`: insurer Transparency-in-Coverage files
# dated February-March 2023, 54 payers, exported to our target codes. It holds
# DRG 470 and 473 for most payers and the full basket only for Humana, and six
# of the fourteen outpatient codes, so it is kept at the code level in the
# schema of payer-hospital-rates.csv rather than summarized into baskets. One
# median per payer per code per hospital, as 5-payer.R does. Rates are keyed to
# a TIN, an NPI or an EIN; an EIN that hc-atlas maps to more than one CCN is a
# system filing and is left unassigned. Professional-fee rows are a physician's
# charge under the hospital's TIN and are dropped.

ap <- read_csv("data/input/dolthub/allpayers-rates-target.csv",
               col_types = cols(negotiated_rate = col_double(), .default = col_character())) %>%
  filter(billing_class == "institutional", negotiated_rate > 0)

xw_npi <- xw %>% select(npi, ccn_npi = ccn)
xw_ein <- read_csv("../hc-atlas/data/output/npi-ccn-crosswalk-enriched.csv",
                   col_types = cols(.default = col_character()), na = c("", "NA")) %>%
  filter(!is.na(ein), !is.na(ccn)) %>%
  distinct(ein, ccn) %>%
  group_by(ein) %>%
  filter(n() == 1) %>%
  ungroup() %>%
  rename(ccn_ein = ccn)

payer_2023 <- ap %>%
  left_join(xw_npi, by = c("tin_value" = "npi"), relationship = "many-to-one") %>%
  left_join(xw_ein, by = c("tin_value" = "ein"), relationship = "many-to-one") %>%
  mutate(ccn = if_else(tin_type == "npi", ccn_npi, ccn_ein)) %>%
  filter(!is.na(ccn)) %>%
  mutate(code_type = if_else(billing_code_type == "MS-DRG", "MS-DRG", "CPT/HCPCS"),
         methodology_normalized = if_else(negotiated_type == "fee schedule",
                                          "fee schedule", "case rate")) %>%
  group_by(ccn, payer, code = billing_code, code_type, methodology_normalized) %>%
  summarize(standard_charge = median(negotiated_rate), n_group_rates = n(), .groups = "drop") %>%
  mutate(rate_category = "negotiated",
         payer_type = "Commercial",
         payer_category = classify_payer(payer),
         price_date = as.Date("2023-03-01"))

write_csv(payer_2023, "data/output/dolthub-payer-rates.csv")
message("Wrote data/output/dolthub-payer-rates.csv: ",
        format(nrow(payer_2023), big.mark = ","), " ccn x payer x code rates, ",
        n_distinct(payer_2023$ccn), " hospitals, ", n_distinct(payer_2023$payer), " payers")
