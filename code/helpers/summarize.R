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

# The outpatient basket is every target code OPPS pays on its own APC in all of
# 2021-2026: the five ED visit levels, four imaging studies, echocardiography,
# knee replacement and arthroscopy, EGD, and left heart catheterization. Office
# visits (paid as G0463), labs (lab fee schedule), and the ECG (packaged) have
# no OPPS rate of their own to divide by.

basket_opps <- c("99281", "99282", "99283", "99284", "99285",
                 "70553", "74177", "71046", "72148", "93306",
                 "27447", "29881", "43239", "93452")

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
  "TRICARE|HUMANA MILITARY|TRIWEST|VETERAN|ALL PRODUCTS VA|CHAMPVA|VACCN|",
  # Abbreviations hospitals use for the same programs. A bare MA or MM is not
  # matched (Massachusetts plans, plan-field noise); only with a plan type after it.
  "\\bMCR\\b|\\bMCD\\b|MMCR|MCAID|MCARE|SENIOR|HOSPICE|\\bSNP\\b|",
  "\\bMA\\s*(HMO|PPO|PFFS|-\\s*ALL)|\\bMM\\s*-\\s*ALL PLANS")

# The Medicare Advantage rows, for a basket of their own. A hospital does not
# negotiate with traditional Medicare, so a Medicare rate posted under a
# carrier's name is an MA contract; a row named only "Medicare" is the FFS
# schedule and is left out, as are Medicaid, TRICARE and VA.
ma_pattern <- paste0(
  "MEDICARE|\\bMCR\\b|MCARE|MMCR|\\bMAPD\\b|MA-?PD|D-?SNP|\\bSNP\\b|DUAL ELIG|SENIOR|",
  "\\bMA\\s*(HMO|PPO|PFFS|-\\s*ALL)")
ma_not <- paste0(
  "MEDICAID|MEDI-CAL|MEDICAL ASSISTANCE|TITLE XIX|\\bMCD\\b|MCAID|\\bMM\\s*-\\s*ALL PLANS|",
  "TRICARE|HUMANA MILITARY|TRIWEST|VETERAN|ALL PRODUCTS VA|CHAMPVA|VACCN|HOSPICE|",
  "^\\s*(TRADITIONAL |ORIGINAL |STRAIGHT )?MEDICARE( FFS| PART [AB]| FEE.FOR.SERVICE)?\\s*$")

# The Medicaid rows, managed-care plans and the state schedule alike, since
# states commonly tie MCO payment to the FFS schedule and a hospital's file
# rarely says which it posted. Dual-eligible plans are MA contracts and stay out.
# Program words only: the Medicaid-focused carriers (CareSource, AmeriHealth
# Caritas, Meridian) also sell exchange plans, so a carrier name selects both.
mcd_pattern <- paste0(
  "MEDICAID|MEDI-CAL|MEDICAL ASSISTANCE|TITLE XIX|\\bMCD\\b|MCAID|\\bCHIP\\b|",
  "\\bMM\\s*-\\s*ALL PLANS")
mcd_not <- paste0(
  "D-?SNP|DUAL ELIG|MEDICARE|\\bMCR\\b|MCARE|\\bMAPD\\b|MMCR|",
  "TRICARE|HUMANA MILITARY|TRIWEST|VETERAN|CHAMPVA|VACCN|",
  "\\bQHP\\b|QUALIFIED HEALTH|EXCHANGE|MARKETPLACE")

# Which program a negotiated row belongs to, from the patterns above. The
# payer-side tables have no plan column; their rates are already per payer.
# Used by the baskets and by the code-level panel, so the two agree.
classify_program <- function(payer, plan, payer_type) {
  pp <- toupper(paste(payer, coalesce(plan, "")))
  p  <- toupper(coalesce(payer, ""))
  case_when(
    (str_detect(pp, ma_pattern) | payer_type %in% "Medicare") &
      !str_detect(pp, ma_not) & !str_detect(p, ma_not)              ~ "ma",
    (str_detect(pp, mcd_pattern) | payer_type %in% "Medicaid") &
      !str_detect(pp, mcd_not)                                       ~ "medicaid",
    payer_type %in% "Commercial" & !str_detect(pp, medicaid_ma)      ~ "commercial",
    TRUE                                                             ~ "other")
}

# Some files, concentrated in NC, IA, NY and PA, carry a Medicaid plan at the
# same figure as one of the hospital's commercial contracts for the code. That
# is a commercial rate under a Medicaid label, not a Medicaid price, so a
# Medicaid row within 1% of any commercial rate for the same group and code is
# dropped. (Dropping everything at or above the lowest commercial rate instead
# removes two fifths of hospitals and lowers the median.) `d` carries a
# `program` column; `keys` is the group a file's rates share.
drop_medicaid_echoes <- function(d, keys) {
  comm_rates <- d %>%
    filter(program == "commercial") %>%
    distinct(across(all_of(c(keys, "code"))), comm_rate = standard_charge)
  d <- d %>% mutate(.row = row_number())
  matched <- d %>%
    filter(program == "medicaid") %>%
    select(.row, all_of(c(keys, "code")), standard_charge) %>%
    inner_join(comm_rates, by = c(keys, "code"), relationship = "many-to-many") %>%
    filter(abs(standard_charge - comm_rate) / standard_charge < 0.01) %>%
    distinct(.row)
  d %>% anti_join(matched, by = ".row") %>% select(-.row)
}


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

medicare_basket_pay <- function(fy = 2025, codes = basket_drg) {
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
    filter(code %in% codes)
}


# Medicare payment per outpatient basket code -------------------------------
# OPPS Addendum B for one calendar year: the national unadjusted payment rate
# per HCPCS code, which is already at wage index 1.0, the outpatient analogue of
# the IPPS denominator above. Read straight from the January release zip. The
# layout changes over the years (tab-delimited text through 2022, CSV after,
# and a different number of title rows each year), so the header row is found
# by its "HCPCS Code" label.

opps_basket_pay <- function(cy, codes = basket_opps) {
  zips <- list.files("data/input/payment-rates-apc", full.names = TRUE,
                     pattern = paste0(cy, ".*\\.zip$"))
  zips <- zips[str_detect(toupper(basename(zips)), "ADDENDUM[ _-]?B")]
  if (length(zips) == 0) stop("no OPPS Addendum B zip for CY", cy)

  members <- unzip(zips[1], list = TRUE)$Name
  member <- members[str_detect(members, "\\.(csv|txt)$")][1]
  lines <- read_lines(unz(zips[1], member), locale = locale(encoding = "latin1"))
  # The title row also says "by HCPCS Code", so the match is anchored to the
  # start of the row.
  hdr <- which(str_detect(lines, "^[\t,\"]*HCPCS Code"))[1]
  if (is.na(hdr)) stop("no header row in ", member)
  delim <- if (str_ends(member, "txt")) "\t" else ","

  b <- read_delim(I(paste(lines[hdr:length(lines)], collapse = "\n")), delim = delim,
                  col_types = cols(.default = col_character()), show_col_types = FALSE,
                  name_repair = "unique_quiet")
  names(b) <- str_squish(names(b))

  b %>%
    transmute(code = str_trim(`HCPCS Code`),
              mcare_pay = parse_number(`Payment Rate`)) %>%
    filter(code %in% codes, !is.na(mcare_pay))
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

# `side` picks the basket. "ip" is the eight DRGs over the IPPS payment for the
# fiscal year posted; "op" is the fourteen outpatient codes over the OPPS
# payment for the calendar year posted (OPPS runs on calendar years). The
# outpatient index needs seven of its fourteen codes, the same half-plus share
# as six of eight.
#
# `program` picks the payers. "commercial" is the set described above. "ma" is
# the Medicare Advantage rows (ma_pattern), the same basket and denominator, so
# the two ratios are directly comparable within a hospital. MA contracts are
# priced at or near Medicare, so the floor is 50% rather than 85%: it still
# removes Medicaid rates filed under an MA-looking name while keeping an MA
# rate a little under the IPPS payment. "medicaid" is the Medicaid rows
# (mcd_pattern), which run well below Medicare, so the floor there is 10%,
# enough to drop a zero or a mis-keyed cent value and nothing else.

standardized_basket <- function(rates_detail, basket_ref = NULL, keys = "ccn",
                                date_col = NULL, side = "ip", program = "commercial") {
  # Hospitals price outpatient codes mostly on a fee schedule, a dollar amount
  # per code like an OPPS rate; an outpatient "case rate" is usually a bundled
  # episode (an ED case rate runs about four times the OPPS visit payment). So
  # the outpatient side keeps fee-schedule rows as well.
  if (side == "ip") {
    codes <- basket_drg; ctype <- "MS-DRG"; min_n <- 6
    meth <- "case rate"
  } else {
    codes <- basket_opps; ctype <- "CPT/HCPCS"; min_n <- 7
    meth <- c("case rate", "fee schedule")
  }

  if (is.null(date_col) && side == "ip") {
    # A source with no date gets one vintage, which is the Oria path.
    mcare_pay <- medicare_basket_pay()
    pay_keys  <- "code"
  } else if (side == "ip") {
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
  } else {
    # Addendum B is on disk for 2021-2026; dates outside take the nearest year,
    # as on the inpatient side.
    rates_detail <- rates_detail %>%
      mutate(fy = if (is.null(date_col)) 2026L else year(.data[[date_col]]),
             fy = pmin(pmax(fy, 2021L), 2026L))
    mcare_pay <- map_dfr(sort(unique(rates_detail$fy)),
                         ~ opps_basket_pay(.x) %>% mutate(fy = .x))
    pay_keys  <- c("code", "fy")
  }

  if (!"plan" %in% names(rates_detail)) rates_detail$plan <- NA_character_

  basket_src <- rates_detail %>%
    filter(code_type == ctype, rate_category == "negotiated",
           methodology_normalized %in% meth,
           !is.na(ccn), code %in% codes, standard_charge > 0) %>%
    mutate(program = classify_program(payer, plan, payer_type))
  if (program == "medicaid") basket_src <- drop_medicaid_echoes(basket_src, keys)

  floor <- c(commercial = 0.85, ma = 0.50, medicaid = 0.10)[[program]]
  basket_src <- basket_src %>%
    filter(program == !!program) %>%
    left_join(mcare_pay %>% select(all_of(c(pay_keys, "mcare_pay"))), by = pay_keys) %>%
    filter(standard_charge >= floor * mcare_pay)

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
    filter(std_n >= min_n) %>%
    mutate(std_price   = round(std_index * basket_dollar),
           mcare_ratio = round(mcare_ratio, 2)) %>%
    left_join(basket_payers, by = keys)

  vintages <- if (is.null(date_col) && side == "ip") "FY2025" else
    paste0(if (side == "ip") "FY" else "CY", paste(sort(unique(mcare_pay$fy)), collapse = "/"))

  message("Standardized ", program, " ", side, " basket: ", nrow(basket), " ",
          paste(keys, collapse = " x "), " groups (>=", min_n, " of ", length(codes),
          " codes); reference basket $", round(basket_dollar),
          "; Medicare denominator ", vintages)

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
    left_join(standardized_basket(rates_detail, basket_ref, keys, date_col), by = keys) %>%
    # The outpatient basket takes the same column names with an op_ prefix, so
    # mcare_ratio is inpatient and op_mcare_ratio outpatient.
    left_join(standardized_basket(rates_detail, NULL, keys, date_col, side = "op") %>%
                rename_with(~ paste0("op_", .x), -all_of(keys)),
              by = keys) %>%
    # Medicare Advantage baskets under ma_ and ma_op_, on the same codes and
    # denominators as the commercial ones. Empty for the payer side, whose
    # Transparency-in-Coverage files carry commercial contracts only.
    left_join(standardized_basket(rates_detail, NULL, keys, date_col, program = "ma") %>%
                rename_with(~ paste0("ma_", .x), -all_of(keys)),
              by = keys) %>%
    left_join(standardized_basket(rates_detail, NULL, keys, date_col, side = "op", program = "ma") %>%
                rename_with(~ paste0("ma_op_", .x), -all_of(keys)),
              by = keys) %>%
    left_join(standardized_basket(rates_detail, NULL, keys, date_col, program = "medicaid") %>%
                rename_with(~ paste0("mcd_", .x), -all_of(keys)),
              by = keys) %>%
    left_join(standardized_basket(rates_detail, NULL, keys, date_col, side = "op", program = "medicaid") %>%
                rename_with(~ paste0("mcd_op_", .x), -all_of(keys)),
              by = keys)

  summary %>%
    rename_with(~ paste0(prefix, "_", .x), -all_of(keys))
}
