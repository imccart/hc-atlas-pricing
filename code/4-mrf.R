# Meta --------------------------------------------------------------------

## Title:         Own-Archive MRF Rates
## Author:        Ian McCarthy
## Date Created:  2026-08-17
## Description:   Parses the scraper-bot's hospital MRF archive on D02 into a
##                rate table matching oria-hospital-rates.csv, then summarizes
##                it the same way 3-oria.R does. This is our own copy of the
##                hospital postings, so it does not depend on Trilliant.
##
##                D02 is read-only from here: the archive is opened over the
##                admin share and nothing is written back.
##
##                One pass over the files. CSV layouts are read in R; JSON is
##                collected and handed to python in a single batch, because
##                jsonlite needs roughly thirteen times longer on the same file.

# 1. Inventory ---------------------------------------------------------------
# Filenames are <YYYY-MM-DD>_<sha8>.<ext>.gz. The sha8 is the content hash, so
# distinct (folder, sha8) pairs are the genuinely distinct postings; 83% of the
# files on disk are byte-identical re-captures. Take the most recent posting
# per hospital, matching the cross-sectional shape of the Oria summary.

if (!file.exists("data/output/mrf-file-inventory.csv")) {
  message("Walking the archive...")

  files <- list.files(mrf_archive, recursive = TRUE, full.names = FALSE)

  inv <- tibble(rel = files) %>%
    separate(rel, into = c("folder", "fname"), sep = "/", extra = "merge") %>%
    mutate(file_date = str_extract(fname, "^\\d{4}-\\d{2}-\\d{2}"),
           sha8      = str_extract(fname, "(?<=_)[0-9a-f]{8}"),
           ext       = str_replace(str_extract(fname, "(?<=_[0-9a-f]{8}\\.).+$"), "\\.gz$", "")) %>%
    filter(!is.na(sha8))

  write_csv(inv, "data/output/mrf-file-inventory.csv")
  message("  ", format(nrow(inv), big.mark = ","), " files, ",
          n_distinct(inv$folder), " folders, ",
          format(nrow(distinct(inv, folder, sha8)), big.mark = ","), " distinct postings")
}

inv <- read_csv("data/output/mrf-file-inventory.csv", show_col_types = FALSE)

# Parse every folder, not just the ones already named after a CCN. About a
# quarter carry Oria's internal ids (oria_<n>) and one bucket named NA holds
# every capture whose identity never resolved -- together a bit under half the
# archive, and not a random half, since they are exactly the hospitals whose
# identification already failed. Restricting to CCN folders would build the
# selection into the panel silently.
#
# Parsing does not need the CCN: a price row is (code, payer, rate) whatever the
# hospital is called. Identity is a label attached afterwards, so it is read off
# each file's own header on the same pass (see mrf_meta_from_lines) and written
# beside the rates for a later name/NPI match to resolve.

targets <- inv %>%
  group_by(folder) %>%
  slice_max(file_date, n = 1, with_ties = FALSE) %>%
  ungroup() %>%
  transmute(folder, fname, file_date,
            ccn = if_else(str_detect(folder, "^[0-9]{5}[0-9A-Z]$"), folder, NA_character_),
            path = file.path(mrf_archive, folder, fname))

message("Postings to parse: ", format(nrow(targets), big.mark = ","),
        "  (", sum(!is.na(targets$ccn)), " already CCN-identified, ",
        sum(is.na(targets$ccn)), " needing identity from the file)")

# 2. Parse -------------------------------------------------------------------
# Single pass. Each file is opened once: CSV layouts are read on the spot, JSON
# paths are set aside for the python batch below.

if (!file.exists("data/output/mrf-hospital-rates.csv")) {

  csv_rates <- vector("list", nrow(targets))
  json_paths <- character(0)
  json_ccns  <- character(0)
  status     <- vector("list", nrow(targets))

  t0 <- Sys.time()
  for (i in seq_len(nrow(targets))) {
    r <- tryCatch(mrf_read_file(targets$path[i]),
                  error = function(e) tibble(layout = "error", reason = conditionMessage(e)))

    if (identical(r$layout[1], "json")) {
      json_paths <- c(json_paths, targets$path[i])
      json_ccns  <- c(json_ccns,  targets$folder[i])
    } else if (is.na(r$reason[1])) {
      csv_rates[[i]] <- r %>% mutate(folder = targets$folder[i])
    }
    status[[i]] <- tibble(folder = targets$folder[i], layout = r$layout[1],
                          reason = r$reason[1], n_rows = sum(is.na(r$reason)),
                          hospital_name = r$hospital_name[1], npi = r$npi[1])

    if (i %% 100 == 0) {
      el <- as.numeric(difftime(Sys.time(), t0, units = "mins"))
      message("  ", i, "/", nrow(targets), "  ", round(el), "m elapsed, ~",
              round(el / i * (nrow(targets) - i)), "m left")
    }
  }

  csv_rates <- bind_rows(csv_rates)
  message("CSV layouts: ", format(nrow(csv_rates), big.mark = ","), " rows")

  json_rates <- mrf_read_json_batch(tibble(ccn = json_ccns, path = json_paths))
  message("JSON: ", if (is.null(json_rates)) 0 else format(nrow(json_rates), big.mark = ","), " rows")
  json_meta <- if (is.null(json_rates)) NULL else attr(json_rates, "meta")
  if (!is.null(json_rates)) json_rates <- json_rates %>% rename(folder = ccn)

  rates <- bind_rows(csv_rates, json_rates) %>%
    left_join(targets %>% select(folder, ccn), by = "folder") %>%
    select(folder, ccn, code, code_type, label, setting, rate_category,
           standard_charge, payer, plan, payer_category, methodology_normalized,
           payer_type)

  # Identity as each posting declares it. Folders already named after a CCN need
  # nothing further; the rest are resolved from npi or hospital_name later.
  identity <- bind_rows(
    bind_rows(status) %>% select(folder, hospital_name, npi),
    if (is.null(json_meta)) NULL else
      json_meta %>% transmute(folder = ccn, hospital_name, npi)
  ) %>%
    filter(!is.na(hospital_name) | !is.na(npi)) %>%
    distinct(folder, .keep_all = TRUE) %>%
    left_join(targets %>% select(folder, ccn), by = "folder")

  write_csv(rates, "data/output/mrf-hospital-rates.csv")
  write_csv(bind_rows(status), "data/output/mrf-parse-status.csv")
  write_csv(identity, "data/output/mrf-hospital-identity.csv")
  message("Identity captured for ", nrow(identity), " folders (",
          sum(is.na(identity$ccn)), " still needing a CCN match)")
  message("Wrote data/output/mrf-hospital-rates.csv: ",
          format(nrow(rates), big.mark = ","), " rows, ",
          n_distinct(rates$folder), " postings (",
          n_distinct(rates$ccn[!is.na(rates$ccn)]), " with a CCN)")
}

# 3. Hospital-level summary --------------------------------------------------
# Same summary code as the Oria path, so the mrf_ columns line up with the
# oria_ ones already in the panel.

rates <- read_csv("data/output/mrf-hospital-rates.csv",
                  col_types = cols(ccn = col_character(), code = col_character(),
                                   standard_charge = col_double(), .default = col_character()))

# Clean again on read: the rates file on disk predates mrf_clean_text, and a
# stray non-UTF8 payer name is enough to stop the whole summary.
rates <- rates %>%
  mutate(across(any_of(c("payer", "plan", "setting", "label")), mrf_clean_text))

# summarize_hospital_rates drops rows with no ccn, so the unidentified folders
# sit in the rates file until the identity match fills them in.
mrf_summary <- summarize_hospital_rates(rates, prefix = "mrf")

write_csv(mrf_summary, "data/output/mrf-hospital-summary.csv")
message("Wrote data/output/mrf-hospital-summary.csv: ",
        format(nrow(mrf_summary), big.mark = ","), " hospitals")
