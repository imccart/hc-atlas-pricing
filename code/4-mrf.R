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
                na = character()) %>%
  mutate(root = mrf_archive)

# The Wayback captures are local and fixed, so they are listed on every run
# rather than cached. A capture with the same content hash as one of ours is the
# same posting, and the earliest-capture rule below dates it to the Wayback copy.
wb <- tibble(rel = list.files(mrf_wayback, recursive = TRUE, full.names = FALSE)) %>%
  separate(rel, into = c("folder", "fname"), sep = "/", extra = "merge") %>%
  mutate(file_date = as.Date(str_extract(fname, "^\\d{4}-\\d{2}-\\d{2}")),
         sha8      = str_extract(fname, "(?<=_)[0-9a-f]{8}"),
         ext       = str_replace(str_extract(fname, "(?<=_[0-9a-f]{8}\\.).+$"), "\\.gz$", ""),
         root      = mrf_wayback) %>%
  filter(!is.na(sha8))

inv <- bind_rows(inv, wb)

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

# The unit of parsing is the posting, meaning a distinct content hash within a
# folder. Reading only the newest posting per hospital would give one price per
# hospital and no way to follow prices as they change, which is what the panel
# is for. The hash is what makes this cheap: a hospital that republishes an
# unchanged file re-uses its hash, so a second posting means the content really
# differs. Keeping the earliest capture of each hash dates it to when we first
# saw that content rather than to the most recent re-download.
targets <- inv %>%
  mutate(unit = paste(folder, sha8, sep = "/")) %>%
  group_by(unit) %>%
  slice_min(file_date, n = 1, with_ties = FALSE) %>%
  ungroup() %>%
  transmute(unit, folder, fname, file_date, sha8,
            ccn = if_else(str_detect(folder, "^[0-9]{5}[0-9A-Z]$"), folder, NA_character_),
            path = file.path(root, folder, fname))

# Units already in the parse status have been read, so keying the guard on that
# file means a grown archive picks up where the last run stopped. A unit marked
# unreachable is the exception: it was never actually read, so it is left out of
# the guard and tried again.
done <- if (file.exists("data/output/mrf-parse-status.csv"))
  read_csv("data/output/mrf-parse-status.csv", show_col_types = FALSE) %>%
    filter(layout != "unreachable") %>%
    pull(unit) else character(0)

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

  # A file that cannot be opened at all comes back carrying only layout and
  # reason, so a metadata field pulled off it is absent rather than NA. Status
  # is appended to a CSV, and a batch missing a column would write a short
  # header and misalign every later append.
  field1 <- function(x, nm) if (is.null(x[[nm]])) NA_character_ else as.character(x[[nm]][1])

  t0 <- Sys.time()
  # A dropped share reports every remaining posting as unreachable in
  # milliseconds, so a run that keeps going finishes early, exits clean, and
  # writes a panel missing most of its hospitals. Stop instead, keeping whatever
  # was read; the next run resumes from there.
  aborted <- FALSE
  n_gone  <- 0L

  for (i in seq_len(nrow(todo))) {
    r <- tryCatch(mrf_read_file(todo$path[i]),
                  error = function(e) tibble(layout = "error", reason = conditionMessage(e)))

    n_gone <- if (identical(r$layout[1], "unreachable")) n_gone + 1L else 0L
    if (n_gone >= 50) {
      aborted <- TRUE
      message("\nArchive unreachable for 50 postings in a row, stopping at ",
              todo$path[i])
      break
    }

    if (identical(r$layout[1], "json")) {
      json_paths <- c(json_paths, todo$path[i])
      json_units <- c(json_units, todo$unit[i])
    } else if (is.na(r$reason[1])) {
      csv_rates[[i]] <- r %>% mutate(unit = todo$unit[i])
    }
    # last_updated_on and version ride along here rather than in a separate
    # read. They are already on every row mrf_read_file returns, and status is
    # the one per-posting table, so this is where the panel gets its date.
    status[[i]] <- tibble(unit = todo$unit[i], folder = todo$folder[i],
                          file_date = todo$file_date[i],
                          layout = r$layout[1],
                          reason = r$reason[1], n_rows = sum(is.na(r$reason)),
                          hospital_name = field1(r, "hospital_name"),
                          npi = field1(r, "npi"),
                          last_updated_on = field1(r, "last_updated_on"),
                          version = field1(r, "version"))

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

  # A JSON posting declares itself only through the python batch, which runs
  # after the loop, so its status row leaves the loop with no name, NPI, date or
  # version. Fill those in here rather than reading the files a second time.
  status <- bind_rows(status)
  if (!is.null(json_meta)) {
    status <- status %>%
      left_join(json_meta %>%
                  transmute(unit = ccn, j_name = hospital_name, j_npi = npi,
                            j_last = last_updated_on, j_version = version),
                by = "unit") %>%
      mutate(hospital_name   = coalesce(hospital_name, j_name),
             npi             = coalesce(npi, j_npi),
             last_updated_on = coalesce(last_updated_on, j_last),
             version         = coalesce(version, j_version)) %>%
      select(-j_name, -j_npi, -j_last, -j_version)
  }

  write_csv(status, "data/output/mrf-parse-status.csv",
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

  # Everything read up to the break is on disk, so stop here rather than build a
  # summary and a panel out of a fraction of the archive.
  if (aborted) {
    stop("Archive went away mid-run. Rates and status for the postings read so ",
         "far are saved; re-run once \\\\ian-desktop-02 is reachable and the ",
         "parse will resume from there.")
  }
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

# Now that a hospital contributes several postings, identity carries across
# them. Every folder except NA is one hospital, so a CCN found for any of its
# postings applies to the rest, which matters because only some headers in a
# folder carry an NPI and a hospital whose identity flickered between postings
# would appear as a price series with holes in it. Fold in only where the
# folder's identified postings agree, and before the address pass below, so the
# postings this resolves are never read a second time.
folder_ccn <- resolved %>%
  filter(folder != "NA", !is.na(ccn)) %>%
  distinct(folder, ccn) %>%
  add_count(folder) %>%
  filter(n == 1) %>%
  select(folder, folder_ccn = ccn)

resolved <- resolved %>%
  left_join(folder_ccn, by = "folder") %>%
  mutate(from_folder = is.na(ccn) & !is.na(folder_ccn),
         ccn = coalesce(ccn, folder_ccn)) %>%
  select(-folder_ccn)

message("  plus ", sum(resolved$from_folder),
        " from another posting in the same folder")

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
               filter(n_rows > 0) %>% distinct(unit),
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

# 3c. Date each posting ------------------------------------------------------
# The panel is keyed on what the prices reflect, not on when the scraper found
# them. last_updated_on is the hospital's own statement of that date and is on
# roughly four postings in five; the rest fall back to the capture date, which
# date_source records so they can be dropped. A version date after the capture
# is a forward-dated effective date rather than a date the prices were in force,
# so it falls back as well.

# A unit that was unreachable on one run and read on a later one has two status
# rows. Drop the unreachable one and keep a single row per unit, since this
# table joins onto the rates and a duplicate here would duplicate prices.
price_date <- read_csv("data/output/mrf-parse-status.csv", show_col_types = FALSE) %>%
  filter(layout != "unreachable") %>%
  distinct(unit, .keep_all = TRUE) %>%
  transmute(unit,
            captured = as.Date(file_date),
            posted   = mrf_parse_date(last_updated_on),
            posted   = if_else(!is.na(posted) & posted > captured, as.Date(NA), posted),
            price_date  = coalesce(posted, captured),
            date_source = if_else(is.na(posted), "captured", "posted"))

message("Posting dates: ", sum(price_date$date_source == "posted"),
        " from the hospital's own last_updated_on, ",
        sum(price_date$date_source == "captured"), " falling back to capture date")

# The posting key: which hospital each posting belongs to and what date its
# prices carry. Resolving it costs the whole of §3 and §3b, so write it out —
# anything working from the rate rows needs it, and re-deriving it in a second
# script is how the two drift apart.
resolved %>%
  left_join(price_date %>% select(unit, price_date, date_source), by = "unit") %>%
  select(unit, folder, ccn, price_date, date_source) %>%
  write_csv("data/output/mrf-posting-key.csv")

# 4. Hospital x posting-date summary -----------------------------------------
# Same summary code as the Oria path, so the mrf_ columns line up with the
# oria_ ones already in the panel. Oria has no version dimension and stays one
# row per hospital; this one is one row per hospital per posting date.

rates <- read_csv("data/output/mrf-hospital-rates.csv",
                  col_types = cols(ccn = col_character(), code = col_character(),
                                   standard_charge = col_double(), .default = col_character()))

# Clean again on read: the rates file on disk predates mrf_clean_text, and a
# stray non-UTF8 payer name is enough to stop the whole summary.
rates <- rates %>%
  mutate(across(any_of(c("payer", "plan", "setting", "label")), mrf_clean_text))

# Take the CCN from the resolution above, not from the folder name. The inner
# joins also drop the postings that still have no identity and, since every
# parsed posting has a status row, nothing is lost on the date side.
rates <- rates %>%
  select(-ccn) %>%
  inner_join(resolved %>% select(unit, ccn), by = "unit") %>%
  inner_join(price_date %>% select(unit, price_date, date_source), by = "unit")

message("Rates cover ", format(n_distinct(rates$ccn), big.mark = ","),
        " hospitals across ", format(nrow(distinct(rates, ccn, price_date)), big.mark = ","),
        " hospital-dates")

mrf_summary <- summarize_hospital_rates(rates, prefix = "mrf",
                                        keys = c("ccn", "price_date"),
                                        date_col = "price_date")

# Two postings can share a hospital and a date, either because the file landed
# in both a CCN folder and the NA bucket or because a hospital revised its file
# without moving its own version date. They are already pooled in the summary;
# these columns say how many rows went in and whether any of them was dated by
# the hospital rather than by our capture.
mrf_summary <- mrf_summary %>%
  left_join(rates %>%
              group_by(ccn, price_date) %>%
              summarize(mrf_n_postings = n_distinct(unit),
                        mrf_date_source = if_else(any(date_source == "posted"),
                                                  "posted", "captured"),
                        .groups = "drop"),
            by = c("ccn", "price_date"))

write_csv(mrf_summary, "data/output/mrf-hospital-summary.csv")
message("Wrote data/output/mrf-hospital-summary.csv: ",
        format(nrow(mrf_summary), big.mark = ","), " hospital-dates, ",
        format(n_distinct(mrf_summary$ccn), big.mark = ","), " hospitals, ",
        sum(mrf_summary$mrf_date_source == "posted"), " dated by the hospital")
