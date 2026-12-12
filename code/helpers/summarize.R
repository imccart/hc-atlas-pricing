# Meta --------------------------------------------------------------------

## Title:         Hospital-Level Rate Summary
## Author:        Ian McCarthy
## Date Created:  2026-08-17
## Description:   Collapses a hospital x service x payer rate table to one row
##                per CCN, including the case-mix-standardized DRG basket price
##                and commercial-to-Medicare ratio. Shared by 3-oria.R
##                (Trilliant Oria) and 4-mrf.R (own archive) so both sources are
##                summarized identically and their columns are comparable.
##
##                `keys` is the grouping key, "ccn" by default. 4-mrf.R passes
##                c("ccn", "price_date") so each version a hospital posted gets
##                its own row and prices can be followed over time; Oria has no
##                version dimension and keeps the default.

# Standardized basket definition --------------------------------------------
# Eight MS-DRGs are widely posted in the MRF (heart failure, sepsis, joint
# replacement, bowel, spine); the rest are sparse. Scoring every hospital on this
# same fixed basket removes case-mix differences, so variation reflects price.

basket_drg <- c("291", "871", "292", "470", "330", "329", "743", "473")

# Medicaid / Medicare-Advantage payers the MRF mistags as Commercial. These post
# Medicaid-level rates (15-42% of Medicare) and have to come out by name.
# TRICARE and VA Community Care come out too, since both pay on Medicare's DRG
# rates by statute or contract. A bare "VA" is not matched, as it would also
# catch Virginia plan names. The
# name is matched against payer and plan together, since many files name the
# insurer as payer and put the program in the plan ("AETNA" / "MEDICARE
# ADVANTAGE"), and those MA rates sit near Medicare and clear the 85% floor.

medicaid_ma <- paste0(
  "MEDICAID|MEDI-CAL|MEDICAL ASSISTANCE|TITLE XIX|BETTER HEALTH|COMMUNITY PLAN|",
  "AMERIGROUP|WELLCARE|MOLINA|CARESOURCE|MERIDIAN HEALTH|PEACH STATE|SUNSHINE HEALTH|",
  "SUPERIOR HEALTHPLAN|AMERIHEALTH CARITAS|HEALTHY BLUE|MEDICARE|\\bMAPD\\b|D-?SNP|DUAL ELIG|",
  "TRICARE|HUMANA MILITARY|TRIWEST|VETERAN|ALL PRODUCTS VA|CHAMPVA|VACCN")


# Medicare payment per basket DRG -------------------------------------------
# IPPS final rule for one fiscal year, in research-data. Payment per
# relative-weight unit = operating standardized amount (labor + nonlabor at wage
# index 1.0) + national capital federal rate; payment for a DRG = that x the DRG
# relative weight — a case-mix- and geography-neutral denominator.
#
# FY2021 through FY2026 are on disk. The commercial rates being compared span
# several years, so the denominator follows the year the prices were posted
# rather than sitting at one vintage; a fixed denominator would mix commercial
# price growth with drift in the Medicare benchmark. CMS fiscal years start
# Oct 1, so a price dated March 2026 belongs to FY2026.

ipps_fiscal_year <- function(d) if_else(month(d) >= 10, year(d) + 1L, year(d))

medicare_basket_pay <- function(fy = 2025) {
  ipps_dir <- "data/input/payment-rates-ipps"

  br <- read_csv(file.path(ipps_dir, "base-rates.csv"), show_col_types = FALSE) %>%
    filter(fy == !!fy)
  if (nrow(br) == 0) stop("no IPPS base rates on file for FY", fy)
  mcare_per_weight <- br$operating_labor[1] + br$operating_nonlabor[1] + br$capital_federal_rate[1]

  # Table 5's filename carries the rule number, which changes every year, and
  # its title block spans one or two lines depending on the vintage, so find
  # both rather than hardcoding them. Correction-notice copies are skipped so
  # the weights sit on the same final-rule basis as the base rates above.
  dir5 <- file.path(ipps_dir, "DRG Weights", paste0("FY", fy))
  f5 <- list.files(dir5, pattern = "Table.?_?5.*\\.txt$", full.names = TRUE)
  f5 <- f5[!str_detect(basename(f5), "-CN")]
  if (length(f5) == 0) stop("no Table 5 text file in ", dir5)

  # skip counts records, not physical lines, and Table 5's title is one quoted
  # record that wraps onto a second line in some vintages. Counting lines
  # therefore over-skips and turns the header into the first data row, which
  # costs the lowest-numbered DRG and is invisible in the output. Try the first
  # few and keep the read whose first column is actually the MS-DRG header.
  t5 <- NULL
  for (s in 0:3) {
    # Rejected candidates are title rows, whose blank fields draw a name-repair
    # message that says nothing about the read that is finally kept.
    cand <- suppressMessages(suppressWarnings(
      read_tsv(f5[1], skip = s, show_col_types = FALSE,
               col_types = cols(.default = col_character()))))
    if (str_starts(str_trim(names(cand)[1]), "MS-DRG")) {
      t5 <- cand
      break
    }
  }
  if (is.null(t5)) stop("could not locate the Table 5 header in ", f5[1])

  # Column 7 is the weight in both layouts: FY2021-FY2023 label it "Weights",
  # FY2024 onward split it into "Weights - Before Cap" (still column 7) and
  # "Weights - 10% Cap Applied". Before-cap is the like-for-like series.
  names(t5)[c(1, 7)] <- c("msdrg", "weight")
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
#
# The reference is pooled over every row handed in, including every posting date
# when `keys` carries one. Recomputing it within each period would renormalize
# the index each time and define away exactly the price growth the panel is for.

standardized_basket <- function(rates_detail, basket_ref = NULL, keys = "ccn",
                                date_col = NULL) {
  if (is.null(date_col)) {
    # A source with no date gets one vintage, which is the Oria path.
    mcare_pay <- medicare_basket_pay()
    pay_keys  <- "code"
  } else {
    # Dates outside the vintages on disk take the nearest one rather than
    # dropping the rows. Only a handful of postings claim a date that early,
    # and an unpriced row would look like a hospital with no rates at all.
    avail <- read_csv("data/input/payment-rates-ipps/base-rates.csv",
                      show_col_types = FALSE)$fy
    rates_detail <- rates_detail %>%
      mutate(fy = ipps_fiscal_year(.data[[date_col]]),
             fy = pmin(pmax(fy, min(avail)), max(avail)))
    mcare_pay <- map_dfr(sort(unique(rates_detail$fy)),
                         ~ medicare_basket_pay(.x) %>% mutate(fy = .x))
    pay_keys  <- c("code", "fy")
  }

  # The payer-side tables have no plan column; their rates are already per payer.
  payer_plan <- if ("plan" %in% names(rates_detail))
    paste(rates_detail$payer, coalesce(rates_detail$plan, "")) else rates_detail$payer

  basket_src <- rates_detail %>%
    mutate(payer_plan = toupper(payer_plan)) %>%
    filter(code_type == "MS-DRG", rate_category == "negotiated",
           methodology_normalized == "case rate", payer_type == "Commercial",
           !is.na(ccn), code %in% basket_drg, standard_charge > 0,
           !str_detect(payer_plan, medicaid_ma)) %>%
    select(-payer_plan) %>%
    left_join(mcare_pay %>% select(all_of(c(pay_keys, "mcare_pay"))), by = pay_keys) %>%
    filter(standard_charge >= 0.85 * mcare_pay)

  basket_rates <- basket_src %>%
    group_by(across(all_of(c(keys, "code")))) %>%
    summarize(rate = median(standard_charge), mcare_pay = first(mcare_pay), .groups = "drop")

  # How many payers the index is a median over. Carried because the index is
  # only comparable across dates to the extent the payer set is: a hospital that
  # posts eleven payers and then nine produces a change with no rate having
  # moved. Roughly half the upper-tail movement between postings is this rather
  # than repricing, so a comparison over time should condition on it.
  basket_payers <- basket_src %>%
    group_by(across(all_of(keys))) %>%
    summarize(n_basket_payers = n_distinct(payer), .groups = "drop")

  if (is.null(basket_ref)) {
    basket_ref <- basket_rates %>%
      group_by(code) %>%
      summarize(ref = median(rate), .groups = "drop")
  }
  basket_dollar <- mean(basket_ref$ref)   # dollar value of the reference basket

  basket <- basket_rates %>%
    left_join(basket_ref, by = "code") %>%
    mutate(rel = rate / ref, mratio = rate / mcare_pay) %>%
    group_by(across(all_of(keys))) %>%
    summarize(std_n = n(),
              std_index   = mean(rel),
              mcare_ratio = mean(mratio),
              .groups = "drop") %>%
    filter(std_n >= 6) %>%
    mutate(std_price   = round(std_index * basket_dollar),
           mcare_ratio = round(mcare_ratio, 2)) %>%
    left_join(basket_payers, by = keys)

  vintages <- if (is.null(date_col)) "FY2025" else
    paste0("FY", paste(sort(unique(mcare_pay$fy)), collapse = "/"))

  message("Standardized basket: ", nrow(basket), " ",
          paste(keys, collapse = " x "), " groups (>=6 of 8 DRGs); reference basket $",
          round(basket_dollar), "; Medicare denominator ", vintages)

  basket
}


# Hospital-level summary ----------------------------------------------------
# One row per group in `keys`, which is one row per CCN by default and one row
# per CCN x posting date for the own archive. Commercial negotiated rates only.
# `prefix` names the source and is prepended to every column except the keys, so
# 3-oria.R yields oria_* and 4-mrf.R yields mrf_*, and both can sit side by side
# in the panel.

summarize_hospital_rates <- function(rates_detail, prefix, basket_ref = NULL,
                                     keys = "ccn", date_col = NULL) {
  commercial <- rates_detail %>%
    filter(rate_category == "negotiated",
           payer_category %in% commercial_cats,
           !is.na(ccn))

  summary <- commercial %>%
    group_by(across(all_of(keys))) %>%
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
        group_by(across(all_of(keys))) %>%
        summarize(median_ip = median(standard_charge, na.rm = TRUE),
                  n_ip = n(), .groups = "drop"),
      by = keys
    ) %>%
    left_join(
      commercial %>%
        filter(code_type == "CPT/HCPCS") %>%
        group_by(across(all_of(keys))) %>%
        summarize(median_op = median(standard_charge, na.rm = TRUE),
                  n_op = n(), .groups = "drop"),
      by = keys
    ) %>%
    left_join(standardized_basket(rates_detail, basket_ref, keys, date_col), by = keys)

  summary %>%
    rename_with(~ paste0(prefix, "_", .x), -all_of(keys))
}
