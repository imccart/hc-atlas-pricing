# Meta --------------------------------------------------------------------

## Title:         Oria MRF Extraction and Processing
## Author:        Ian McCarthy
## Date Created:  2026-03-09
## Description:   Extracts hospital metadata and negotiated rates from Oria
##                parquet files. Cleans codes, harmonizes payer names, and
##                produces two outputs:
##                  (1) oria-hospital-rates.csv — detailed hospital × service × payer
##                  (2) oria-hospital-summary.csv — hospital-level medians for panel join

# 1. Hospital metadata -------------------------------------------------------

if (!file.exists("data/output/oria-hospital.csv")) {
  message("Extracting hospital metadata...")

  con_meta <- dbConnect(duckdb(), dbdir = "data/input/oria/mrf_lake.duckdb", read_only = TRUE)

  # last_updated_on is the hospital's own version date, the same field the own
  # archive is keyed on, and Oria carries it for 5,391 of 5,419 completed
  # hospitals. Without it the Oria measures have no date and attach to every
  # year of the panel, which asserts that a rate posted in 2025 was in force in
  # 2010. Take it here so both MRF sources are dated the same way.
  hosp <- dbGetQuery(con_meta, "
    SELECT hospital_id, hospital_name, hospital_address, hospital_city,
           hospital_state, last_updated_on, version, total_charges_count, status
    FROM hospitals
    WHERE status = 'completed'
  ") %>% as_tibble()

  mrf <- dbGetQuery(con_meta, "
    SELECT hospital_id, filename FROM mrf_metadata WHERE filename IS NOT NULL
  ") %>% as_tibble()

  dbDisconnect(con_meta, shutdown = TRUE)

  mrf <- mrf %>%
    mutate(ein = str_extract(filename, "^\\d{9}")) %>%
    filter(!is.na(ein)) %>%
    select(hospital_id, ein) %>%
    distinct(hospital_id, .keep_all = TRUE)

  hosp <- hosp %>% left_join(mrf, by = "hospital_id")

  message("  ", nrow(hosp), " hospitals, ", sum(!is.na(hosp$ein)), " with EIN")
  write_csv(hosp, "data/output/oria-hospital.csv")
}

# 2. Rate extraction ---------------------------------------------------------

if (!file.exists("data/output/oria-rates-drg.csv") ||
    !file.exists("data/output/oria-rates-cpt.csv")) {

  con <- dbConnect(duckdb())

  states <- list.dirs("data/input/oria/parquet/standard_charge_details",
                      recursive = FALSE, full.names = FALSE) %>%
    str_extract("(?<=hospital_state=).+") %>%
    na.omit()

  message("Extracting rates across ", length(states), " states...")

  query_state <- function(state, code_filter) {
    dir <- paste0("data/input/oria/parquet/standard_charge_details/hospital_state=", state)
    sql_for <- function(path) paste0(
      "SELECT hospital_id, description, ms_drg, cpt, hcpcs, ",
      "payer_name, plan_name, methodology_normalized, payer_type, ",
      "standard_charge_dollar, gross_charge, discounted_cash, minimum, maximum, ",
      "setting, billing_class ",
      "FROM read_parquet('", path, "') WHERE ", code_filter
    )
    # One file per hospital. If the state read fails, read the files one at a
    # time so an unreadable file costs that hospital rather than the state.
    tryCatch(dbGetQuery(con, sql_for(paste0(dir, "/*.parquet"))), error = function(e) {
      message("  ", state, " failed as a whole; reading its files one at a time")
      map_dfr(list.files(dir, pattern = "\\.parquet$", full.names = TRUE), function(f) {
        tryCatch(dbGetQuery(con, sql_for(f)), error = function(e) {
          message("    unreadable: ", f)
          NULL
        })
      })
    })
  }

  extract_all_states <- function(code_filter) {
    results <- list()
    for (st in states) {
      df <- query_state(st, code_filter)
      if (!is.null(df) && nrow(df) > 0) results[[st]] <- as_tibble(df)
    }
    if (length(results) == 0) return(tibble())
    bind_rows(results)
  }

  unpivot_rates <- function(raw) {
    if (nrow(raw) == 0) return(tibble())
    dedup_cols <- c("hospital_id", "description", "ms_drg", "cpt", "hcpcs")
    bind_rows(
      raw %>% filter(!is.na(standard_charge_dollar), standard_charge_dollar > 0) %>%
        mutate(standard_charge = standard_charge_dollar, rate_category = "negotiated"),
      raw %>% filter(!is.na(gross_charge), gross_charge > 0) %>%
        distinct(across(all_of(dedup_cols)), .keep_all = TRUE) %>%
        mutate(standard_charge = gross_charge, rate_category = "gross",
               payer_name = NA_character_, plan_name = NA_character_),
      raw %>% filter(!is.na(discounted_cash), discounted_cash > 0) %>%
        distinct(across(all_of(dedup_cols)), .keep_all = TRUE) %>%
        mutate(standard_charge = discounted_cash, rate_category = "cash",
               payer_name = NA_character_, plan_name = NA_character_),
      raw %>% filter(!is.na(minimum), minimum > 0) %>%
        distinct(across(all_of(dedup_cols)), .keep_all = TRUE) %>%
        mutate(standard_charge = minimum, rate_category = "min",
               payer_name = NA_character_, plan_name = NA_character_),
      raw %>% filter(!is.na(maximum), maximum > 0) %>%
        distinct(across(all_of(dedup_cols)), .keep_all = TRUE) %>%
        mutate(standard_charge = maximum, rate_category = "max",
               payer_name = NA_character_, plan_name = NA_character_)
    ) %>%
      mutate(hcpcs_cpt = coalesce(cpt, hcpcs)) %>%
      select(hospital_id, description, ms_drg, hcpcs_cpt,
             payer_name, plan_name, methodology_normalized, payer_type,
             standard_charge, rate_category, setting, billing_class)
  }

  drg_in <- paste0("'", target_drgs$code, "'", collapse = ", ")
  cpt_in <- paste0("'", target_cpts$code, "'", collapse = ", ")

  if (!file.exists("data/output/oria-rates-drg.csv")) {
    drg_rates <- extract_all_states(paste0("ms_drg IN (", drg_in, ")")) %>%
      unpivot_rates()
    message("  DRG: ", format(nrow(drg_rates), big.mark = ","), " rows")
    write_csv(drg_rates, "data/output/oria-rates-drg.csv")
  }

  if (!file.exists("data/output/oria-rates-cpt.csv")) {
    cpt_rates <- extract_all_states(
      paste0("(cpt IN (", cpt_in, ") OR hcpcs IN (", cpt_in, "))")
    ) %>% unpivot_rates()
    message("  CPT: ", format(nrow(cpt_rates), big.mark = ","), " rows")
    write_csv(cpt_rates, "data/output/oria-rates-cpt.csv")
  }

  dbDisconnect(con, shutdown = TRUE)
}

message("Oria extraction complete.")

# 3. Code standardization and payer harmonization ----------------------------

rates <- bind_rows(
  fread("data/output/oria-rates-drg.csv") %>% as_tibble(),
  fread("data/output/oria-rates-cpt.csv") %>% as_tibble()
) %>%
  rename(payer = payer_name, plan = plan_name) %>%
  mutate(standard_charge = as.numeric(standard_charge))

# Unified code column
rates <- rates %>%
  mutate(
    code = case_when(
      !is.na(ms_drg) & ms_drg != "" ~ as.character(ms_drg),
      !is.na(hcpcs_cpt) & hcpcs_cpt != "" ~ as.character(hcpcs_cpt),
      TRUE ~ NA_character_
    ),
    code_type = case_when(
      !is.na(ms_drg) & ms_drg != "" ~ "MS-DRG",
      !is.na(hcpcs_cpt) & hcpcs_cpt != "" ~ "CPT/HCPCS",
      TRUE ~ NA_character_
    )
  )

# Keep target codes, drop invalid charges
rates <- rates %>%
  inner_join(target_codes %>% select(code, code_type, label),
             by = c("code", "code_type")) %>%
  filter(!is.na(standard_charge), is.finite(standard_charge), standard_charge > 0)

message("Cleaned rates: ", format(nrow(rates), big.mark = ","), " rows")

# Payer classification (classify_payer lives in code/helpers/payer.R, shared
# with 4-mrf.R so both sources classify payers identically)

rates <- rates %>%
  mutate(payer_category = if_else(
    rate_category == "negotiated",
    classify_payer(payer),
    NA_character_
  ))

# 4. EIN crosswalk to CCN ---------------------------------------------------

hosp <- fread("data/output/oria-hospital.csv") %>%
  as_tibble() %>%
  rename(oria_name = hospital_name, oria_state = hospital_state) %>%
  mutate(ein = as.character(ein),
         price_date = mrf_parse_date(as.character(last_updated_on))) %>%
  select(hospital_id, oria_name, hospital_city, oria_state, ein, price_date)

crosswalk_ein <- fread("../hc-atlas/data/output/npi-ccn-crosswalk-enriched.csv") %>%
  as_tibble() %>%
  filter(!is.na(ein), ein != "") %>%
  mutate(ein = str_pad(ein, width = 9, side = "left", pad = "0")) %>%
  select(ein, ccn) %>%
  distinct(ein, .keep_all = TRUE)

hosp <- hosp %>% left_join(crosswalk_ein, by = "ein")

matched_ein <- sum(!is.na(hosp$ccn))
message("Oria EIN-to-CCN match: ", matched_ein, " / ", nrow(hosp),
        " (", round(100 * matched_ein / nrow(hosp), 1), "%)")

# 4b. Fuzzy name matching for unmatched hospitals ---------------------------

# Reference: HCRIS hospitals (most recent name per CCN)
hcris_ref <- hcris_reference()

# Unmatched Oria hospitals
unmatched <- hosp %>%
  filter(is.na(ccn)) %>%
  select(hospital_id, oria_name, oria_city = hospital_city, oria_state) %>%
  mutate(clean_city = tolower(trimws(oria_city)))

message("Fuzzy matching ", nrow(unmatched), " unmatched Oria hospitals against ",
        nrow(hcris_ref), " HCRIS hospitals...")

fuzzy_matches <- fuzzy_match_ccn(
  unmatched %>% transmute(id = as.character(hospital_id), name = oria_name,
                          city = oria_city, state = oria_state),
  hcris_ref) %>%
  mutate(hospital_id = as.integer(id)) %>%
  select(hospital_id, ccn, score, strategy)

if (nrow(fuzzy_matches) > 0) {
  # Deduplicate: one CCN per hospital_id (best score wins)
  fuzzy_matches <- fuzzy_matches %>%
    group_by(hospital_id) %>%
    slice_max(score, n = 1) %>%
    ungroup()

  # Diagnostic: save match pairs for review
  fuzzy_diagnostic <- fuzzy_matches %>%
    left_join(unmatched %>% select(hospital_id, oria_name, oria_city = clean_city, oria_state),
              by = "hospital_id") %>%
    left_join(hcris_ref %>% select(ccn, hcris_name = ref_name, hcris_city = clean_city,
                                   hcris_state = ref_state),
              by = "ccn") %>%
    arrange(score) %>%
    select(hospital_id, oria_name, oria_city, oria_state, ccn, hcris_name, hcris_city, hcris_state,
           score, strategy)
  write_csv(fuzzy_diagnostic, "data/output/oria-fuzzy-matches.csv")
  message("Wrote data/output/oria-fuzzy-matches.csv: ", nrow(fuzzy_diagnostic),
          " matches for review")

  # Apply fuzzy matches to unmatched hospitals
  hosp <- hosp %>%
    left_join(fuzzy_matches %>% select(hospital_id, ccn_fuzzy = ccn), by = "hospital_id") %>%
    mutate(ccn = coalesce(ccn, ccn_fuzzy)) %>%
    select(-ccn_fuzzy)
}

matched_total <- sum(!is.na(hosp$ccn))
matched_fuzzy <- matched_total - matched_ein
message("Fuzzy name match: ", matched_fuzzy, " new matches")
message("Total Oria-to-CCN: ", matched_total, " / ", nrow(hosp),
        " (", round(100 * matched_total / nrow(hosp), 1), "%)")

# 5. Detailed output: hospital × service × payer ----------------------------

rates_detail <- rates %>%
  inner_join(hosp %>% select(hospital_id, oria_name, oria_state, ccn, price_date),
             by = "hospital_id") %>%
  filter(!is.na(price_date)) %>%
  select(hospital_id, ccn, oria_name, oria_state, price_date,
         code, code_type, label, setting,
         rate_category, standard_charge,
         payer, plan, payer_category,
         methodology_normalized, payer_type)

write_csv(rates_detail, "data/output/oria-hospital-rates.csv")
message("Wrote data/output/oria-hospital-rates.csv: ",
        format(nrow(rates_detail), big.mark = ","), " rows")

# 6. Hospital-level summary for panel join -----------------------------------

# One row per CCN and posting date, commercial negotiated rates only, plus the
# standardized eight-DRG basket price and commercial-to-Medicare ratio. The
# summary itself lives in code/helpers/summarize.R, shared with 4-mrf.R so the
# Oria columns and the own-archive columns are built the same way and stay
# comparable. Oria holds one MRF per hospital, so dating it adds a column
# rather than rows — but it is the column that stops the panel asserting a 2025
# rate was in force in 2010.

oria_summary <- summarize_hospital_rates(rates_detail, prefix = "oria",
                                         keys = c("ccn", "price_date"),
                                         date_col = "price_date")

write_csv(oria_summary, "data/output/oria-hospital-summary.csv")
message("Wrote data/output/oria-hospital-summary.csv: ",
        format(nrow(oria_summary), big.mark = ","), " hospital-dates, ",
        n_distinct(oria_summary$ccn), " hospitals, ",
        format(min(oria_summary$price_date)), " to ",
        format(max(oria_summary$price_date)))
