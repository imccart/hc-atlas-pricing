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

# na = character() matters: one folder is literally named NA, and the default
# reader turns that name into a missing value, which silently collapses the
# whole bucket to a single row.
inv <- read_csv("data/output/mrf-file-inventory.csv", show_col_types = FALSE,
                na = character())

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

# The unit of parsing is the hospital, which is the folder everywhere except in
# the NA bucket. That one directory holds every capture whose identity never
# resolved, so it mixes thousands of different hospitals under a single name.
# Taking the most recent posting per folder there would read one file and throw
# the rest away, so inside NA the unit is the distinct content hash instead.
targets <- inv %>%
  mutate(unit = if_else(folder == "NA", paste(folder, sha8, sep = "/"), folder)) %>%
  group_by(unit) %>%
  slice_max(file_date, n = 1, with_ties = FALSE) %>%
  ungroup() %>%
  transmute(unit, folder, fname, file_date, sha8,
            ccn = if_else(str_detect(folder, "^[0-9]{5}[0-9A-Z]$"), folder, NA_character_),
            path = file.path(mrf_archive, folder, fname))

# Units already in the parse status have been read. Only the NA bucket is new
# on this pass, but keying the guard on the status file rather than on the NA
# name means a grown archive also picks up where the last run stopped.
done <- if (file.exists("data/output/mrf-parse-status.csv"))
  read_csv("data/output/mrf-parse-status.csv", show_col_types = FALSE)$unit else character(0)

todo <- targets %>% filter(!unit %in% done)

message("Postings: ", format(nrow(targets), big.mark = ","), " total, ",
        format(length(done), big.mark = ","), " already parsed, ",
        format(nrow(todo), big.mark = ","), " to read  (",
        sum(!is.na(todo$ccn)), " already CCN-identified, ",
        sum(is.na(todo$ccn)), " needing identity from the file)")

# 2. Parse -------------------------------------------------------------------
# Single pass. Each file is opened once: CSV layouts are read on the spot, JSON
# paths are set aside for the python batch below.

if (nrow(todo) > 0) {

  csv_rates <- vector("list", nrow(todo))
  json_paths <- character(0)
  json_units <- character(0)
  status     <- vector("list", nrow(todo))

  t0 <- Sys.time()
  for (i in seq_len(nrow(todo))) {
    r <- tryCatch(mrf_read_file(todo$path[i]),
                  error = function(e) tibble(layout = "error", reason = conditionMessage(e)))

    if (identical(r$layout[1], "json")) {
      json_paths <- c(json_paths, todo$path[i])
      json_units <- c(json_units, todo$unit[i])
    } else if (is.na(r$reason[1])) {
      csv_rates[[i]] <- r %>% mutate(unit = todo$unit[i])
    }
    status[[i]] <- tibble(unit = todo$unit[i], folder = todo$folder[i],
                          layout = r$layout[1],
                          reason = r$reason[1], n_rows = sum(is.na(r$reason)),
                          hospital_name = r$hospital_name[1], npi = r$npi[1])

    if (i %% 100 == 0) {
      el <- as.numeric(difftime(Sys.time(), t0, units = "mins"))
      message("  ", i, "/", nrow(todo), "  ", round(el), "m elapsed, ~",
              round(el / i * (nrow(todo) - i)), "m left")
    }
  }

  csv_rates <- bind_rows(csv_rates)
  message("CSV layouts: ", format(nrow(csv_rates), big.mark = ","), " rows")

  json_rates <- mrf_read_json_batch(tibble(ccn = json_units, path = json_paths))
  message("JSON: ", if (is.null(json_rates)) 0 else format(nrow(json_rates), big.mark = ","), " rows")
  json_meta <- if (is.null(json_rates)) NULL else attr(json_rates, "meta")
  if (!is.null(json_rates)) json_rates <- json_rates %>% rename(unit = ccn)

  rates <- bind_rows(csv_rates, json_rates)

  # A batch can produce no rates at all -- a re-parse of postings that turn out
  # to be chargemasters is the normal case -- and an empty bind_rows has no
  # columns to join on. Status is still written, so those postings count as
  # read and the resume guard does not offer them again.
  if (nrow(rates) > 0) {
    rates <- rates %>%
      left_join(todo %>% select(unit, folder, ccn), by = "unit") %>%
      select(unit, folder, ccn, code, code_type, label, setting, rate_category,
             standard_charge, payer, plan, payer_category, methodology_normalized,
             payer_type)

    # append only onto a file that exists: write_csv(append = TRUE) omits the
    # header, so on a clean rebuild an unconditional TRUE writes headerless CSVs.
    write_csv(rates, "data/output/mrf-hospital-rates.csv",
              append = file.exists("data/output/mrf-hospital-rates.csv"))
  }

  write_csv(bind_rows(status), "data/output/mrf-parse-status.csv",
            append = file.exists("data/output/mrf-parse-status.csv"))
  message("Appended ", format(nrow(rates), big.mark = ","), " rows from ",
          if (nrow(rates) == 0) 0 else n_distinct(rates$unit), " postings")

  # Identity as each posting declares it, rebuilt over the whole status file so
  # it stays consistent with what has been parsed so far. Folders already named
  # after a CCN need nothing further; the rest are resolved from npi or
  # hospital_name later.
  # The existing file goes in last and loses ties. It is here because JSON
  # postings declare themselves only through json_meta, which exists only on a
  # run that actually parsed JSON; rebuilding from the status file alone drops
  # every JSON identity as soon as a later run re-reads some other subset.
  identity <- bind_rows(
    read_csv("data/output/mrf-parse-status.csv", show_col_types = FALSE) %>%
      mutate(folder = if_else(is.na(folder), "NA", folder)) %>%
      select(unit, folder, hospital_name, npi),
    if (is.null(json_meta)) NULL else
      json_meta %>% transmute(unit = ccn, folder = str_remove(unit, "/.*$"),
                              hospital_name, npi),
    if (!file.exists("data/output/mrf-hospital-identity.csv")) NULL else
      read_csv("data/output/mrf-hospital-identity.csv",
               col_types = cols(.default = col_character())) %>%
        select(unit, folder, hospital_name, npi)
  ) %>%
    filter(!is.na(hospital_name) | !is.na(npi)) %>%
    distinct(unit, .keep_all = TRUE) %>%
    mutate(ccn = if_else(str_detect(folder, "^[0-9]{5}[0-9A-Z]$"), folder, NA_character_))

  write_csv(identity, "data/output/mrf-hospital-identity.csv")
  message("Identity captured for ", format(nrow(identity), big.mark = ","),
          " postings (", sum(is.na(identity$ccn)), " still needing a CCN match)")
}

# 3. Resolve identity to a CCN -----------------------------------------------
# Postings from the NA bucket and the oria_ folders have no CCN in their folder
# name, but most declare a type 2 NPI in their own header. hc-atlas already
# maintains the NPI to CCN crosswalk, so read its output rather than matching
# again here -- the same reuse the fuzzy-matching TODO in CLAUDE.md asks for.

xwalk <- read_csv("../hc-atlas/data/output/npi-ccn-crosswalk-enriched.csv",
                  col_types = cols(.default = col_character())) %>%
  select(npi, xw_ccn = ccn)

# A posting can declare one NPI per campus covered by the filing, pipe-joined
# into a single header field, so the raw string matches nothing. Split them and
# take the match only where every NPI the crosswalk recognizes points at the
# same CCN; a filing spanning two hospitals is left for the name pass rather
# than pinned to an arbitrary one of its campuses.
npi_ccn <- read_csv("data/output/mrf-hospital-identity.csv",
                    col_types = cols(.default = col_character())) %>%
  select(unit, npi) %>%
  filter(!is.na(npi)) %>%
  separate_rows(npi, sep = "\\|") %>%
  mutate(npi = str_trim(npi)) %>%
  filter(npi != "") %>%
  inner_join(xwalk, by = "npi") %>%
  distinct(unit, xw_ccn) %>%
  add_count(unit) %>%
  filter(n == 1) %>%
  select(unit, xw_ccn)

# Start from every parsed posting, not from the identity file: a folder already
# named after a CCN needs no header at all, and 1,886 postings declared neither
# a name nor an NPI. The crosswalk only fills the gaps the folder name leaves.
resolved <- targets %>%
  select(unit, folder, ccn) %>%
  left_join(npi_ccn, by = "unit") %>%
  mutate(from_crosswalk = is.na(ccn) & !is.na(xw_ccn),
         ccn = coalesce(ccn, xw_ccn))

message("CCN from the folder name or the NPI crosswalk: ",
        sum(!is.na(resolved$ccn)), " postings (",
        sum(resolved$from_crosswalk), " through the crosswalk)")

# 3b. Name matching for what the crosswalk cannot reach ----------------------
# What is left either declares an NPI that hc-atlas does not carry or declares
# no NPI at all. Their headers do carry a street address, so read it and match
# on name the same way the Oria path does. Only postings that produced rates
# are worth the read.

# Top up rather than rebuild. A re-parse leaves newly readable postings without
# an address, and an all-or-nothing guard would either skip them or re-read
# every header already on file.
have_addr <- if (file.exists("data/output/mrf-hospital-address.csv"))
  read_csv("data/output/mrf-hospital-address.csv", show_col_types = FALSE)$unit else character(0)

need_addr <- resolved %>%
  filter(is.na(ccn), !unit %in% have_addr) %>%
  inner_join(read_csv("data/output/mrf-parse-status.csv", show_col_types = FALSE) %>%
               filter(n_rows > 0) %>% select(unit),
             by = "unit") %>%
  left_join(targets %>% select(unit, path), by = "unit")

if (nrow(need_addr) > 0) {
  message("Reading headers for ", nrow(need_addr), " unmatched postings...")

  addr <- vector("list", nrow(need_addr))
  for (i in seq_len(nrow(need_addr))) {
    addr[[i]] <- tryCatch({
      mat <- mrf_materialize(need_addr$path[i])
      on.exit(if (!is.null(mat$temp)) unlink(mat$temp, recursive = TRUE), add = TRUE)
      det <- mrf_detect_layout(mat$path)
      mrf_meta_from_lines(mrf_head_lines(mat$path), det$header_row) %>%
        transmute(unit = need_addr$unit[i], hospital_name, address)
    }, error = function(e) tibble(unit = need_addr$unit[i],
                                  hospital_name = NA_character_, address = NA_character_))
  }

  write_csv(bind_rows(addr), "data/output/mrf-hospital-address.csv",
            append = file.exists("data/output/mrf-hospital-address.csv"))
}

hcris_ref <- hcris_reference()

# State comes off the end of the address. City is recovered by asking which
# HCRIS city in that state appears in the string, rather than by parsing a
# field whose separators are commas, spaces or underscores depending on vendor.
addr <- read_csv("data/output/mrf-hospital-address.csv", show_col_types = FALSE) %>%
  filter(!is.na(hospital_name), !is.na(address)) %>%
  mutate(flat  = str_squish(str_replace_all(address, "[,_]", " ")),
         state = str_match(flat, "(?i)\\b([a-z]{2})\\s+\\d{5}")[, 2],
         state = coalesce(state, str_match(flat, "(?i)\\b([a-z]{2})\\s*$")[, 2]),
         state = toupper(state))

city_of <- function(flat, st) {
  if (is.na(st)) return(NA_character_)
  cand <- hcris_ref$clean_city[hcris_ref$ref_state == st]
  cand <- unique(cand[!is.na(cand) & nchar(cand) > 3])
  hit <- cand[str_detect(tolower(flat), fixed(cand))]
  if (length(hit) == 0) NA_character_ else hit[which.max(nchar(hit))]
}

addr <- addr %>%
  mutate(city = map2_chr(flat, state, city_of))

message("Addresses parsed: ", sum(!is.na(addr$state)), " with a state, ",
        sum(!is.na(addr$city)), " with a city")

name_matches <- fuzzy_match_ccn(
  addr %>% filter(!is.na(state)) %>%
    transmute(id = unit, name = hospital_name, city = coalesce(city, ""), state),
  hcris_ref)

if (nrow(name_matches) > 0) {
  # Everything found goes to the review file; only the confident half is applied.
  # Below 0.90 the matches are about evenly split between right and wrong, and
  # the wrong ones pair a hospital with a different facility of the same system
  # in the same city (Methodist Rehabilitation to Methodist Charlton, Jackson
  # West to Jackson Memorial). A missing CCN costs coverage, a wrong one files
  # these prices under another hospital.
  name_matches <- name_matches %>%
    left_join(addr %>% select(id = unit, mrf_name = hospital_name, mrf_city = city, state),
              by = "id") %>%
    left_join(hcris_ref %>% select(ccn, hcris_name = ref_name, hcris_city = clean_city),
              by = "ccn") %>%
    arrange(score) %>%
    mutate(applied = score >= 0.90)

  write_csv(name_matches, "data/output/mrf-fuzzy-matches.csv")

  resolved <- resolved %>%
    left_join(name_matches %>% filter(applied) %>% select(unit = id, ccn_fuzzy = ccn),
              by = "unit") %>%
    mutate(ccn = coalesce(ccn, ccn_fuzzy)) %>%
    select(-ccn_fuzzy)
}

message("Fuzzy name match: ", sum(name_matches$applied), " applied, ",
        sum(!name_matches$applied), " below the 0.90 floor and left for review")

resolved <- resolved %>% filter(!is.na(ccn))
message("CCN resolved for ", format(nrow(resolved), big.mark = ","), " postings in total")

posting_date <- inv %>%
  mutate(unit = if_else(folder == "NA", paste(folder, sha8, sep = "/"), folder)) %>%
  group_by(unit) %>%
  summarise(file_date = max(file_date), .groups = "drop")

# 4. Hospital-level summary --------------------------------------------------
# Same summary code as the Oria path, so the mrf_ columns line up with the
# oria_ ones already in the panel.

rates <- read_csv("data/output/mrf-hospital-rates.csv",
                  col_types = cols(ccn = col_character(), code = col_character(),
                                   standard_charge = col_double(), .default = col_character()))

# Clean again on read: the rates file on disk predates mrf_clean_text, and a
# stray non-UTF8 payer name is enough to stop the whole summary.
rates <- rates %>%
  mutate(across(any_of(c("payer", "plan", "setting", "label")), mrf_clean_text))

# Take the CCN from the resolution above, not from the folder name. The inner
# join also drops the postings that still have no identity.
rates <- rates %>%
  select(-ccn) %>%
  inner_join(resolved %>% select(unit, ccn), by = "unit")

# One posting per hospital, the most recent, keeping the cross-sectional shape
# of the Oria summary. A hospital that posted under its own CCN folder and also
# landed in the NA bucket is two postings at this point. Choose among the
# postings that actually yielded rates: the newer capture is sometimes one that
# parsed to nothing, and picking it on date alone drops the hospital entirely.
keep <- rates %>%
  distinct(ccn, unit) %>%
  left_join(posting_date, by = "unit") %>%
  group_by(ccn) %>%
  slice_max(file_date, n = 1, with_ties = FALSE) %>%
  ungroup() %>%
  select(unit, ccn)

rates <- rates %>% semi_join(keep, by = c("unit", "ccn"))

message("Rates cover ", format(nrow(keep), big.mark = ","),
        " hospitals after keeping the most recent posting each")

mrf_summary <- summarize_hospital_rates(rates, prefix = "mrf")

write_csv(mrf_summary, "data/output/mrf-hospital-summary.csv")
message("Wrote data/output/mrf-hospital-summary.csv: ",
        format(nrow(mrf_summary), big.mark = ","), " hospitals")
