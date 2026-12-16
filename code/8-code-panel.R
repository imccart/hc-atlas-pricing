# Meta --------------------------------------------------------------------

## Title:         Hospital x Code Price Panel
## Author:        Ian McCarthy
## Date Created:  2026-12-16
## Description:   The second panel, at the level of a specific service rather
##                than a basket: one row per hospital, source, year, billing
##                code, program (commercial, Medicare Advantage, Medicaid) and
##                payer category, with the median negotiated rate, how many
##                distinct payers stand behind it, and Medicare's payment for the
##                code that year. Every source is extracted to the same 33 target
##                codes, so this is a collapse of the rate files the earlier
##                steps wrote, with the same program classification and Medicaid
##                echo rule the baskets use (helpers/summarize.R). A payer
##                category of "All" pools every payer in the program.
##
##                Sources and their dates: DoltHub hospital files 2021-2023,
##                DoltHub's insurer snapshot of March 2023, Oria 2024-2025, the
##                own archive with its Wayback captures 2023-2026, and the
##                insurers' own files from the quarterly pulls, 2026 on. Within a
##                source a hospital's last posting in a year stands for the year.

# 1. Rate files on one schema ------------------------------------------------

ct <- cols(ccn = col_character(), code = col_character(), standard_charge = col_double(),
           price_date = col_date(), .default = col_character())
keep <- c("ccn", "price_date", "code", "code_type", "rate_category", "standard_charge",
          "payer", "plan", "payer_category", "methodology_normalized", "payer_type")

oria <- read_csv("data/output/oria-hospital-rates.csv", col_types = ct) %>%
  select(all_of(keep)) %>% mutate(source = "oria")

key <- read_csv("data/output/mrf-posting-key.csv",
                col_types = cols(price_date = col_date(), .default = col_character()))
mrf <- read_csv("data/output/mrf-hospital-rates.csv", col_types = ct) %>%
  select(-ccn) %>%
  inner_join(key %>% select(unit, ccn, price_date), by = "unit", relationship = "many-to-one") %>%
  select(all_of(keep)) %>% mutate(source = "mrf")

dlt <- read_csv("data/output/dolthub-hospital-rates.csv", col_types = ct) %>%
  select(all_of(keep)) %>% mutate(source = "dolthub")

# The two insurer-side files have no plan column.
pyr <- bind_rows(
  read_csv("data/output/payer-hospital-rates.csv", col_types = ct) %>% mutate(source = "payer"),
  read_csv("data/output/dolthub-payer-rates.csv", col_types = ct) %>% mutate(source = "dolthub-payer")) %>%
  mutate(plan = NA_character_) %>%
  select(all_of(keep), source)

# The insurer-side files price every CCN in the crosswalk, most of them nursing
# homes and home health agencies; keep the hospitals the basket panel knows.
hospitals <- read_csv("data/output/hospital-price-panel.csv",
                      col_types = cols(ccn = col_character(), .default = col_skip())) %>%
  distinct(ccn)

rates <- bind_rows(oria, mrf, dlt, pyr) %>%
  semi_join(hospitals, by = "ccn") %>%
  filter(rate_category == "negotiated", !is.na(ccn), standard_charge > 0,
         code %in% target_codes$code,
         # Inpatient prices are case rates; outpatient fee-schedule rows are a
         # dollar amount per code too, and an outpatient "case rate" is usually
         # a bundled episode (the same rule as the baskets).
         (code_type == "MS-DRG" & methodology_normalized == "case rate") |
           (code_type == "CPT/HCPCS" & methodology_normalized %in% c("case rate", "fee schedule"))) %>%
  mutate(program = classify_program(payer, plan, payer_type),
         payer_category = coalesce(payer_category, classify_payer(payer))) %>%
  filter(program != "other") %>%
  drop_medicaid_echoes(keys = c("source", "ccn", "price_date"))

rm(oria, mrf, dlt, pyr)

# 2. Last posting per hospital-year within a source -------------------------

rates <- rates %>%
  mutate(year = year(price_date)) %>%
  group_by(source, ccn, year) %>%
  filter(price_date == max(price_date)) %>%
  ungroup()

# 3. Medicare benchmark per code and year ------------------------------------
# IPPS by the fiscal year of the posting for DRGs (all ten target DRGs), OPPS by
# calendar year for the outpatient codes that have an APC payment; office visits,
# labs and the ECG have none and carry NA.

ipps_years <- read_csv("data/input/payment-rates-ipps/base-rates.csv", show_col_types = FALSE)$fy
mcare_ip <- map_dfr(sort(unique(ipps_years)),
                    ~ medicare_basket_pay(.x, codes = target_drgs$code) %>% mutate(fy = .x)) %>%
  select(code, fy, mcare_pay)
mcare_op <- map_dfr(2021:2026,
                    ~ opps_basket_pay(.x, codes = target_cpts$code) %>% mutate(fy = .x))

rates <- rates %>%
  mutate(fy = if_else(code_type == "MS-DRG", ipps_fiscal_year(price_date), year),
         fy = if_else(code_type == "MS-DRG",
                      pmin(pmax(fy, min(ipps_years)), max(ipps_years)),
                      pmin(pmax(fy, 2021L), 2026L))) %>%
  left_join(bind_rows(mcare_ip, mcare_op), by = c("code", "fy"), relationship = "many-to-one")

# 4. Collapse ---------------------------------------------------------------

by_payer <- rates %>%
  group_by(source, ccn, year, price_date, code, code_type, program, payer_category) %>%
  summarize(rate = median(standard_charge), n_rates = n(),
            n_payers = n_distinct(payer), mcare_pay = first(mcare_pay), .groups = "drop")

all_payers <- rates %>%
  group_by(source, ccn, year, price_date, code, code_type, program) %>%
  summarize(rate = median(standard_charge), n_rates = n(),
            n_payers = n_distinct(payer), mcare_pay = first(mcare_pay), .groups = "drop") %>%
  mutate(payer_category = "All")

code_panel <- bind_rows(all_payers, by_payer) %>%
  left_join(target_codes %>% select(code, label), by = "code", relationship = "many-to-one") %>%
  mutate(mcare_ratio = round(rate / mcare_pay, 3)) %>%
  select(source, ccn, year, price_date, code, code_type, label, program, payer_category,
         rate, n_rates, n_payers, mcare_pay, mcare_ratio) %>%
  arrange(ccn, code, program, payer_category, year, source)

write_csv(code_panel, "data/output/hospital-code-panel.csv")
message("Wrote data/output/hospital-code-panel.csv: ",
        format(nrow(code_panel), big.mark = ","), " rows, ",
        n_distinct(code_panel$ccn), " hospitals, ", min(code_panel$year), "-", max(code_panel$year))
