# Meta --------------------------------------------------------------------

## Title:         Hospital-Level Rate Summary
## Author:        Ian McCarthy
## Date Created:  2026-08-17
## Description:   Collapses a hospital x service x payer rate table to one row
##                per CCN, including the case-mix-standardized DRG basket price
##                and commercial-to-Medicare ratio. Shared by 3-oria.R
##                (Trilliant Oria) and 4-mrf.R (own archive) so both sources are
##                summarized identically and their columns are comparable.

# Standardized basket definition --------------------------------------------
# Eight MS-DRGs are widely posted in the MRF (heart failure, sepsis, joint
# replacement, bowel, spine); the rest are sparse. Scoring every hospital on this
# same fixed basket removes case-mix differences, so variation reflects price.

basket_drg <- c("291", "871", "292", "470", "330", "329", "743", "473")

# Medicaid / Medicare-Advantage payers the MRF mistags as Commercial. These post
# Medicaid-level rates (15-42% of Medicare) and have to come out by name.

medicaid_ma <- paste0(
  "MEDICAID|MEDI-CAL|MEDICAL ASSISTANCE|TITLE XIX|BETTER HEALTH|COMMUNITY PLAN|",
  "AMERIGROUP|WELLCARE|MOLINA|CARESOURCE|MERIDIAN HEALTH|PEACH STATE|SUNSHINE HEALTH|",
  "SUPERIOR HEALTHPLAN|AMERIHEALTH CARITAS|HEALTHY BLUE|MEDICARE|\\bMAPD\\b|D-?SNP|DUAL ELIG")


# Medicare payment per basket DRG -------------------------------------------
# FY2025 IPPS final rule, in research-data. Payment per relative-weight unit =
# operating standardized amount (labor + nonlabor at wage index 1.0) + national
# capital federal rate; payment for a DRG = that x the DRG relative weight — a
# case-mix- and geography-neutral denominator. Absolute path: the data/input
# symlink needs admin on this box.

medicare_basket_pay <- function() {
  ipps_dir <- "D:/research-data/payment-rates-ipps"
  br <- read_csv(file.path(ipps_dir, "base-rates.csv"), show_col_types = FALSE)
  mcare_per_weight <- br$operating_labor[1] + br$operating_nonlabor[1] + br$capital_federal_rate[1]
  t5 <- read_tsv(file.path(ipps_dir, "DRG Weights/FY2025/FY2025_FR_Table_5.txt"),
                 skip = 1, show_col_types = FALSE)
  names(t5)[c(1, 7)] <- c("msdrg", "weight")   # col 1 = MS-DRG, col 7 = Weights - Before Cap
  t5 %>%
    transmute(code = as.character(suppressWarnings(as.integer(msdrg))),
              mcare_pay = mcare_per_weight * as.numeric(weight),
              mcare_per_weight = mcare_per_weight) %>%
    filter(code %in% basket_drg)
}


# Standardized basket per hospital ------------------------------------------
# Restrict to the like-for-like commercial set. Three filters, in order:
#  (1) methodology_normalized == "case rate" — drop per-diem / percent-of-charge
#      rows (a few thousand $ for a full admission) that crater the median.
#  (2) payer_type == "Commercial" MINUS the mistagged Medicaid/MA payers above.
#  (3) plausibility floor: drop rates below 85% of the DRG's Medicare payment —
#      commercial inpatient is ~always >= Medicare, so sub-floor "commercial"
#      rates are residual mistagged Medicaid/MA, not real commercial prices.
#
# basket_ref is the cross-hospital median rate per basket DRG. Left NULL it is
# computed from the data in hand, which is right for a single source. Pass the
# reference from another source to put both on the same index scale.

standardized_basket <- function(rates_detail, basket_ref = NULL) {
  mcare_pay <- medicare_basket_pay()

  basket_rates <- rates_detail %>%
    filter(code_type == "MS-DRG", rate_category == "negotiated",
           methodology_normalized == "case rate", payer_type == "Commercial",
           !is.na(ccn), code %in% basket_drg, standard_charge > 0,
           !str_detect(toupper(payer), medicaid_ma)) %>%
    left_join(mcare_pay %>% select(code, mcare_pay), by = "code") %>%
    filter(standard_charge >= 0.85 * mcare_pay) %>%
    group_by(ccn, code) %>%
    summarize(rate = median(standard_charge), mcare_pay = first(mcare_pay), .groups = "drop")

  if (is.null(basket_ref)) {
    basket_ref <- basket_rates %>%
      group_by(code) %>%
      summarize(ref = median(rate), .groups = "drop")
  }
  basket_dollar <- mean(basket_ref$ref)   # dollar value of the reference basket

  basket <- basket_rates %>%
    left_join(basket_ref, by = "code") %>%
    mutate(rel = rate / ref, mratio = rate / mcare_pay) %>%
    group_by(ccn) %>%
    summarize(std_n = n(),
              std_index   = mean(rel),
              mcare_ratio = mean(mratio),
              .groups = "drop") %>%
    filter(std_n >= 6) %>%
    mutate(std_price   = round(std_index * basket_dollar),
           mcare_ratio = round(mcare_ratio, 2))

  message("Standardized basket: ", nrow(basket),
          " hospitals (>=6 of 8 DRGs); reference basket $", round(basket_dollar),
          "; Medicare $/weight ", round(mcare_pay$mcare_per_weight[1]))

  basket
}


# Hospital-level summary ----------------------------------------------------
# One row per CCN. Commercial negotiated rates only. `prefix` names the source
# and is prepended to every column except ccn, so 3-oria.R yields oria_* and
# 4-mrf.R yields mrf_*, and both can sit side by side in the panel.

summarize_hospital_rates <- function(rates_detail, prefix, basket_ref = NULL) {
  commercial <- rates_detail %>%
    filter(rate_category == "negotiated",
           payer_category %in% commercial_cats,
           !is.na(ccn))

  summary <- commercial %>%
    group_by(ccn) %>%
    summarize(
      median_rate = median(standard_charge, na.rm = TRUE),
      mean_rate = mean(standard_charge, na.rm = TRUE),
      n_rates = n(),
      n_codes = n_distinct(code),
      n_payers = n_distinct(payer_category),
      .groups = "drop"
    ) %>%
    # Also compute IP vs OP medians
    left_join(
      commercial %>%
        filter(code_type == "MS-DRG") %>%
        group_by(ccn) %>%
        summarize(median_ip = median(standard_charge, na.rm = TRUE),
                  n_ip = n(), .groups = "drop"),
      by = "ccn"
    ) %>%
    left_join(
      commercial %>%
        filter(code_type == "CPT/HCPCS") %>%
        group_by(ccn) %>%
        summarize(median_op = median(standard_charge, na.rm = TRUE),
                  n_op = n(), .groups = "drop"),
      by = "ccn"
    ) %>%
    left_join(standardized_basket(rates_detail, basket_ref), by = "ccn")

  summary %>%
    rename_with(~ paste0(prefix, "_", .x), -ccn)
}
