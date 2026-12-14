# Meta --------------------------------------------------------------------

## Title:         MRF File Readers
## Author:        Ian McCarthy
## Date Created:  2026-08-17
## Description:   Reads a single hospital machine-readable file from the
##                scraper-bot archive and returns negotiated rates for the
##                target codes only. Hospitals post in several layouts, so the
##                reader detects the layout from the file's own header rather
##                than trusting the declared version, which is unreliable
##                (dates, vendor strings, and even hospital names appear there).
##
##                Layouts, by measured frequency in a 2,000-file sample:
##                  tall - one row per code x payer; payer_name / plan_name cols
##                  wide - one row per code; a column group per payer-plan
##                Anything else is returned empty with a reason, so unsupported
##                files are counted rather than silently dropped.

# Archive locations. D02 is read-only from here. The Wayback Machine's 2023-2024
# captures of the same hospital files sit in the same <folder>/<date>_<sha8>
# layout and are parsed as part of the same archive.
mrf_archive <- "data/input/mrf-archive"
mrf_wayback <- "data/input/mrf-wayback"


# ZIP unwrapping ------------------------------------------------------------
# About one file in seven is a ZIP archive inside the gz wrapper. The declared
# extension does not tell you: files named .xml and .csv are routinely ZIPs,
# because the extension comes from the URL rather than the content. Sniff the
# magic bytes and extract the largest data member to a temp file.
#
# Returns list(path, temp). `temp` is a directory to unlink when done, or NULL
# when the original path was handed back untouched.

mrf_materialize <- function(path) {
  con <- gzfile(path, "rb")
  magic <- tryCatch(readBin(con, "raw", 4), error = function(e) raw(0))
  close(con)
  # Compare as a hex string; identical() on integer-vs-double is always FALSE.
  if (paste(sprintf("%02x", as.integer(magic)), collapse = "") != "504b0304") {
    return(list(path = path, temp = NULL))
  }

  tmp <- tempfile("mrfzip")
  dir.create(tmp)
  zpath <- file.path(tmp, "inner.zip")

  # Stream the gz out to a real file so unzip() can seek it
  inc <- gzfile(path, "rb"); outc <- file(zpath, "wb")
  repeat {
    chunk <- readBin(inc, "raw", 4194304)
    if (length(chunk) == 0) break
    writeBin(chunk, outc)
  }
  close(inc); close(outc)

  members <- tryCatch(unzip(zpath, list = TRUE), error = function(e) NULL)
  if (is.null(members) || nrow(members) == 0) {
    return(list(path = NA_character_, temp = tmp))
  }

  # An Excel workbook is not a container to dig inside. Its data lives in
  # xl/worksheets, which the packaging filter below strips, leaving nothing and
  # reporting the file unreadable -- which is what happened to every xlsx in
  # the archive, most of them named .xml because the extension comes from the
  # URL. Flatten the charges sheet to CSV instead and let the normal readers
  # take it from there.
  if (any(members$Name == "xl/workbook.xml")) return(mrf_flatten_xlsx(zpath, tmp))

  # Skip Office packaging parts; take the largest remaining member
  pick <- members %>%
    filter(!str_detect(Name, "^(_rels|docProps|xl/|word/|\\[Content_Types\\])")) %>%
    arrange(desc(Length)) %>%
    slice_head(n = 1)
  if (nrow(pick) == 0) return(list(path = NA_character_, temp = tmp))

  ok <- tryCatch({ unzip(zpath, files = pick$Name, exdir = tmp); TRUE },
                 error = function(e) FALSE)
  if (!ok) return(list(path = NA_character_, temp = tmp))

  list(path = file.path(tmp, pick$Name), temp = tmp)
}


# XLSX flattening -----------------------------------------------------------
# Workbooks carry the same CMS columns as the CSV postings, so the cheapest
# correct route is to write the charges sheet out as CSV in the temp directory
# and reuse the layout detection and readers unchanged.

mrf_flatten_xlsx <- function(zpath, tmp) {
  xl <- file.path(tmp, "book.xlsx")
  if (!file.rename(zpath, xl)) return(list(path = NA_character_, temp = tmp))

  sheets <- tryCatch(excel_sheets(xl), error = function(e) character(0))
  if (length(sheets) == 0) return(list(path = NA_character_, temp = tmp))

  # Find the sheet that holds charges rather than taking the first one. These
  # workbooks routinely lead with a disclaimer or contact tab, and a few split
  # inpatient and outpatient across sheets.
  pick <- sheets[1]
  for (s in sheets) {
    top <- tryCatch(read_excel(xl, sheet = s, n_max = 30, col_names = FALSE,
                               col_types = "text", .name_repair = "minimal"),
                    error = function(e) NULL)
    if (is.null(top) || nrow(top) == 0) next
    flat <- tolower(apply(top, 1, paste, collapse = ","))
    if (any(str_detect(flat, "payer_name|standard_charge"))) { pick <- s; break }
  }

  dat <- tryCatch(read_excel(xl, sheet = pick, col_names = FALSE,
                             col_types = "text", .name_repair = "minimal"),
                  error = function(e) NULL)
  if (is.null(dat) || nrow(dat) == 0) return(list(path = NA_character_, temp = tmp))

  out <- file.path(tmp, "sheet.csv")
  write_csv(dat, out, col_names = FALSE, na = "")
  list(path = out, temp = tmp)
}


# Header inspection ---------------------------------------------------------
# Reads the first few lines only. Truncating at the last newline keeps a
# multibyte character from being split, which otherwise makes tolower() error.

mrf_head_lines <- function(path, n_lines = 30) {
  # readLines with skipNul is what makes this survive real files. Reading a
  # large byte buffer and calling rawToChar on it fails outright if a single
  # null byte appears anywhere in the window, which discarded plenty of files
  # that were perfectly readable in their first few lines.
  con <- gzfile(path, "rt")
  on.exit(close(con), add = TRUE)
  lines <- tryCatch(readLines(con, n = n_lines, skipNul = TRUE, warn = FALSE),
                    error = function(e) character(0))
  if (length(lines) == 0) return(character(0))
  # iconv hands back NA for a line it cannot convert, and an NA reaching
  # str_starts makes the layout test error out rather than skip the line, which
  # cost a couple of dozen otherwise readable postings. Blank them instead.
  lines <- iconv(lines, "UTF-8", "UTF-8", sub = "")
  replace_na(lines, "")
}

# Column names as posted are not the column names in the spec. The pipe
# separators carry stray spaces often enough to matter ("standard_charge |
# Aetna | PPO | negotiated_dollar", "code | 1 | type"), so squash whitespace
# around every pipe before matching anything. Applied to detection and again to
# the data frame the readers get back, so the two always agree.
mrf_norm_names <- function(x) str_replace_all(str_squish(x), "\\s*\\|\\s*", "|")

# Split one header line into fields. A naive split on commas is wrong here:
# payer names routinely contain a comma inside quotes, as in
# "standard_charge|[KAISER FOUNDATION HEALTH PLAN, INC]|...|negotiated_dollar",
# which fragments the column and hides the pattern the layout test looks for.
mrf_header_fields <- function(line) {
  # na.strings = character() because scan() otherwise turns a field whose text
  # is "NA" into a missing value, and one NA in the vector makes the any()
  # tests below return NA rather than FALSE, which aborts detection.
  f <- tryCatch(scan(text = line, what = "", sep = ",", quote = '"',
                     quiet = TRUE, strip.white = TRUE, na.strings = character()),
                error = function(e) character(0))
  tolower(mrf_norm_names(f))
}

mrf_detect_layout <- function(path) {
  lines <- tryCatch(mrf_head_lines(path), error = function(e) NULL)
  if (is.null(lines) || length(lines) == 0) return(list(layout = "unreadable", header_row = NA_integer_))

  first <- str_trim(lines[1])
  if (str_starts(first, fixed("{")) || str_starts(first, fixed("["))) {
    return(list(layout = "json", header_row = NA_integer_))
  }
  if (str_starts(tolower(first), fixed("<"))) {
    return(list(layout = "xml_or_html", header_row = NA_integer_))
  }

  # The CMS data header is usually line 3, after the two metadata rows, but a
  # quoted hospital name containing a newline pushes it down an unpredictable
  # number of lines, so scan a wide window rather than assuming a position.
  # header_row stays a physical line number because that is what fread's skip
  # counts.
  for (i in seq_len(min(20, length(lines)))) {
    hl <- mrf_header_fields(lines[i])
    if (length(hl) == 0) next
    if (any(hl == "payer_name")) return(list(layout = "tall", header_row = i))
    if (any(str_detect(hl, "^standard_charge\\|.+\\|negotiated_dollar$"))) {
      return(list(layout = "wide", header_row = i))
    }
  }
  list(layout = "unknown", header_row = NA_integer_)
}


# File identity -------------------------------------------------------------
# Most postings name themselves in their own header, which is the only route to
# identifying the folders the scraper could not resolve (the oria_<n> pseudo-ids
# and the NA bucket, together a bit under half the archive). type_2_npi is the
# organizational NPI and crosswalks to CCN directly, so it is worth more than
# the name. Read off the lines already in hand, so this costs nothing extra.
#
# CSV layout: line 1 holds the metadata field names, line 2 their values.

mrf_meta_from_lines <- function(lines, header_row) {
  out <- tibble(hospital_name = NA_character_, npi = NA_character_,
                address = NA_character_, last_updated_on = NA_character_,
                version = NA_character_)
  if (is.na(header_row) || header_row < 3 || length(lines) < 2) return(out)

  nm <- tryCatch(scan(text = lines[1], what = "", sep = ",", quote = '"', quiet = TRUE,
                      strip.white = TRUE, na.strings = character()),
                 error = function(e) character(0))
  # The values record is everything between the names and the data header. It
  # is usually one line, but a quoted hospital name with a newline in it splits
  # the record across several, and reading only lines[2] then returns a
  # fragment. Rejoin on a space so the quoted fields stay intact.
  vl <- tryCatch(scan(text = paste(lines[2:(header_row - 1)], collapse = " "),
                      what = "", sep = ",", quote = '"', quiet = TRUE,
                      strip.white = TRUE, na.strings = character()),
                 error = function(e) character(0))
  if (length(nm) == 0 || length(vl) == 0) return(out)

  nm <- tolower(nm)
  # Try the wanted names in the order given, not in the order they happen to
  # appear in the file. hospital_address and location_name are both present in
  # most postings, and location_name usually comes first, so a positional pick
  # returns the facility label where the street address was wanted.
  pick <- function(want) {
    for (w in want) {
      i <- which(nm == w)
      if (length(i) == 0 || i[1] > length(vl)) next
      v <- str_trim(vl[i[1]])
      if (v != "") return(v)
    }
    NA_character_
  }

  tibble(
    hospital_name   = pick(c("hospital_name")),
    npi             = pick(c("type_2_npi", "npi")),
    address         = pick(c("hospital_address", "location_name", "hospital_location")),
    last_updated_on = pick(c("last_updated_on")),
    version         = pick(c("version"))
  )
}


# Posting date --------------------------------------------------------------
# last_updated_on is the hospital's own statement of what its prices reflect,
# and is what the panel is keyed on. Vendors write it as ISO, as US m/d/Y, and
# occasionally with a time appended, so try the forms rather than one format.

mrf_parse_date <- function(x) {
  iso <- str_extract(x, "[0-9]{4}-[0-9]{2}-[0-9]{2}")
  out <- suppressWarnings(as.Date(iso))

  us <- str_extract(x, "[0-9]{1,2}/[0-9]{1,2}/[0-9]{4}")
  out[is.na(out)] <- suppressWarnings(as.Date(us[is.na(out)], format = "%m/%d/%Y"))

  # A date before the price transparency rule took effect is a template default
  # or a typo, not a price date. Anything the caller rejects falls back to the
  # capture date, so returning NA here is the signal to do that.
  out[!is.na(out) & out < as.Date("2019-01-01")] <- NA
  out
}


# Code extraction -----------------------------------------------------------
# CMS files carry up to several code slots per row (code|1, code|1|type, ...).
# Only one of them is the billing code we want, so stack the slots and keep the
# pairs that match target_codes.

mrf_stack_codes <- function(dt) {
  slots <- names(dt) %>%
    str_subset("^code\\|\\d+$") %>%
    str_extract("\\d+$")
  if (length(slots) == 0) return(NULL)

  map_dfr(slots, function(s) {
    code_col <- paste0("code|", s)
    type_col <- paste0("code|", s, "|type")
    if (!type_col %in% names(dt)) return(NULL)
    tibble(row_id    = seq_len(nrow(dt)),
           raw_code  = str_trim(as.character(dt[[code_col]])),
           raw_type  = toupper(str_trim(as.character(dt[[type_col]]))))
  }) %>%
    filter(!is.na(raw_code), raw_code != "") %>%
    mutate(code_type = case_when(
      raw_type == "MS-DRG"            ~ "MS-DRG",
      raw_type %in% c("CPT", "HCPCS") ~ "CPT/HCPCS",
      TRUE                            ~ NA_character_
    )) %>%
    filter(!is.na(code_type)) %>%
    # MS-DRGs are posted with and without leading zeros ("470" vs "0470")
    mutate(code = if_else(code_type == "MS-DRG",
                          as.character(suppressWarnings(as.integer(raw_code))),
                          raw_code)) %>%
    filter(!is.na(code)) %>%
    inner_join(target_codes %>% select(code, code_type, label),
               by = c("code", "code_type")) %>%
    distinct(row_id, code, code_type, label)
}


# Text hygiene --------------------------------------------------------------
# Hospitals post payer names in whatever encoding their vendor used, so a few
# arrive as Windows-1252 bytes that are not valid UTF-8 (an en dash in
# "Optum Care Network - Kansas City" was the one that surfaced). toupper() errors
# outright on those, which kills the whole summary over a handful of rows out of
# millions. Clean at the boundary rather than defending in every consumer.

mrf_clean_text <- function(x) {
  if (is.null(x)) return(x)
  iconv(as.character(x), "UTF-8", "UTF-8", sub = "")
}


# Payer type ----------------------------------------------------------------
# Oria ships a Commercial / Medicaid / Medicare flag; the CMS schema has no
# equivalent, so derive it from the payer category. The standardized basket in
# helpers/summarize.R filters on payer_type == "Commercial".

mrf_payer_type <- function(payer_category) {
  case_when(
    is.na(payer_category)                                     ~ NA_character_,
    payer_category == "Medicaid MCO"                          ~ "Medicaid",
    payer_category %in% c("Medicare", "Medicare Advantage")   ~ "Medicare",
    payer_category == "Tricare"                               ~ "Other",
    TRUE                                                      ~ "Commercial"
  )
}


# Tall reader ---------------------------------------------------------------

mrf_read_tall <- function(path, header_row) {
  # sep and header both have to be stated. Left to guess, fread reads a header
  # like "description ,code |1,..." as space-delimited and returns one mangled
  # column, and with fill = TRUE it treats a header narrower than the widest
  # data row as data, naming the columns V1..Vn. Either way every column name
  # in the file is lost. Detection has already parsed this header as CSV, so
  # comma is known good by the time we get here.
  dt <- fread(path, skip = header_row - 1, showProgress = FALSE,
              colClasses = "character", fill = TRUE, header = TRUE, sep = ",")
  if (nrow(dt) == 0) return(NULL)
  setnames(dt, mrf_norm_names(names(dt)))

  codes <- mrf_stack_codes(dt)
  if (is.null(codes) || nrow(codes) == 0) return(NULL)

  amount_col <- intersect(c("standard_charge|negotiated_dollar"), names(dt))
  if (length(amount_col) == 0) return(NULL)

  pull_col <- function(nm) if (nm %in% names(dt)) as.character(dt[[nm]]) else NA_character_

  base <- tibble(
    row_id                 = seq_len(nrow(dt)),
    setting                = pull_col("setting"),
    payer                  = pull_col("payer_name"),
    plan                   = pull_col("plan_name"),
    standard_charge        = suppressWarnings(as.numeric(dt[[amount_col[1]]])),
    methodology_normalized = tolower(str_trim(pull_col("standard_charge|methodology")))
  )

  codes %>%
    inner_join(base, by = "row_id") %>%
    filter(!is.na(standard_charge), is.finite(standard_charge), standard_charge > 0) %>%
    select(-row_id)
}


# Wide reader ---------------------------------------------------------------
# One column group per payer-plan. Melt the negotiated_dollar columns, then
# recover payer and plan from the column name. Methodology sits in a parallel
# column with the same payer-plan key.

mrf_read_wide <- function(path, header_row) {
  # sep and header both have to be stated. Left to guess, fread reads a header
  # like "description ,code |1,..." as space-delimited and returns one mangled
  # column, and with fill = TRUE it treats a header narrower than the widest
  # data row as data, naming the columns V1..Vn. Either way every column name
  # in the file is lost. Detection has already parsed this header as CSV, so
  # comma is known good by the time we get here.
  dt <- fread(path, skip = header_row - 1, showProgress = FALSE,
              colClasses = "character", fill = TRUE, header = TRUE, sep = ",")
  if (nrow(dt) == 0) return(NULL)
  setnames(dt, mrf_norm_names(names(dt)))

  codes <- mrf_stack_codes(dt)
  if (is.null(codes) || nrow(codes) == 0) return(NULL)

  # Only the rows carrying a target code need melting
  keep <- sort(unique(codes$row_id))
  dt <- dt[keep, ]
  codes <- codes %>% mutate(row_id = match(row_id, keep))

  dollar_cols <- str_subset(names(dt), "^standard_charge\\|.+\\|negotiated_dollar$")
  if (length(dollar_cols) == 0) return(NULL)

  setting_vec <- if ("setting" %in% names(dt)) as.character(dt[["setting"]]) else NA_character_

  long <- map_dfr(dollar_cols, function(cn) {
    key <- str_replace(str_replace(cn, "^standard_charge\\|", ""), "\\|negotiated_dollar$", "")
    meth_col <- paste0("standard_charge|", key, "|methodology")
    parts <- str_split(key, fixed("|"))[[1]]
    tibble(
      row_id                 = seq_len(nrow(dt)),
      payer                  = parts[1],
      plan                   = if (length(parts) > 1) paste(parts[-1], collapse = "|") else NA_character_,
      standard_charge        = suppressWarnings(as.numeric(dt[[cn]])),
      methodology_normalized = if (meth_col %in% names(dt))
        tolower(str_trim(as.character(dt[[meth_col]]))) else NA_character_,
      setting                = setting_vec
    )
  }) %>%
    filter(!is.na(standard_charge), is.finite(standard_charge), standard_charge > 0)

  codes %>%
    inner_join(long, by = "row_id") %>%
    select(-row_id)
}


# JSON reader ---------------------------------------------------------------
# Handed to Python. R's jsonlite needs about thirteen times longer on the same
# file (326s against 25s on a 37 MB posting holding 336,354 entries), and the
# largest postings are big enough that the difference decides whether a full
# pass takes hours or days. The Python side uses only its standard library, so
# there is nothing to install; the two implementations were cross-checked and
# returned identical row counts.
#
# Batched rather than per-file so one interpreter start covers the whole set.
# `jobs` is a data frame of ccn + path. Returns the parsed rates; the per-file
# status table is attached as an attribute so failures stay countable.

mrf_read_json_batch <- function(jobs, python_exe = "python") {
  if (nrow(jobs) == 0) return(NULL)

  tmp <- tempfile("mrfjson"); dir.create(tmp)
  on.exit(unlink(tmp, recursive = TRUE), add = TRUE)

  codes_path    <- file.path(tmp, "codes.csv")
  manifest_path <- file.path(tmp, "manifest.csv")
  rates_path    <- file.path(tmp, "rates.csv")
  status_path   <- file.path(tmp, "status.csv")
  meta_path     <- file.path(tmp, "meta.csv")

  # Export the target list rather than restating it in Python, so code-lists.R
  # stays the only definition.
  write_csv(target_codes %>% select(code, code_type, label), codes_path)
  write_csv(jobs %>% select(ccn, path), manifest_path)

  script <- "code/helpers/mrf_json.py"
  res <- system2(python_exe,
                 c(shQuote(script), shQuote(codes_path), shQuote(manifest_path),
                   shQuote(rates_path), shQuote(status_path), shQuote(meta_path)),
                 stdout = TRUE, stderr = TRUE)

  if (!file.exists(rates_path)) {
    warning("mrf_json.py produced no output: ", paste(tail(res, 5), collapse = " | "))
    return(NULL)
  }

  rates <- read_csv(rates_path, col_types = cols(ccn = col_character(),
                                                 code = col_character(),
                                                 standard_charge = col_double(),
                                                 .default = col_character()))
  status <- read_csv(status_path, col_types = cols(ccn = col_character(),
                                                   .default = col_guess()))
  meta <- if (file.exists(meta_path))
    read_csv(meta_path, col_types = cols(.default = col_character())) else NULL

  rates <- rates %>%
    mutate(across(any_of(c("payer", "plan", "setting", "label")), mrf_clean_text)) %>%
    mutate(layout = "json", was_zip = NA, reason = NA_character_,
           rate_category = "negotiated",
           payer_category = classify_payer(payer),
           payer_type = mrf_payer_type(payer_category))

  attr(rates, "status") <- status
  attr(rates, "meta") <- meta
  rates
}


# Dispatch ------------------------------------------------------------------
# Returns a tibble of rates, or an empty tibble carrying the reason it produced
# nothing so unsupported files are counted rather than silently lost.

mrf_read_file <- function(path) {
  mat <- tryCatch(mrf_materialize(path),
                  error = function(e) list(path = NA_character_, temp = NULL))
  if (!is.null(mat$temp)) on.exit(unlink(mat$temp, recursive = TRUE), add = TRUE)

  if (is.na(mat$path)) {
    # A file that is not there at all means the archive share dropped out, not a
    # posting we are unable to read, and the two must stay distinct. The resume
    # guard treats any unit with a status row as finished, so filing a network
    # blip as a parse outcome would make it permanent: one outage silently costs
    # those hospitals from every later build.
    if (!file.exists(path)) {
      return(tibble(layout = "unreachable", reason = "archive not reachable"))
    }
    return(tibble(layout = "zip_unreadable", reason = "could not extract zip member"))
  }
  read_path <- mat$path
  was_zip <- !is.null(mat$temp)

  det <- tryCatch(mrf_detect_layout(read_path),
                  error = function(e) list(layout = "unreadable", header_row = NA_integer_))

  meta <- tryCatch(
    mrf_meta_from_lines(mrf_head_lines(read_path), det$header_row),
    error = function(e) mrf_meta_from_lines(character(0), NA_integer_))

  out <- switch(det$layout,
    tall = tryCatch(mrf_read_tall(read_path, det$header_row), error = function(e) NULL),
    wide = tryCatch(mrf_read_wide(read_path, det$header_row), error = function(e) NULL),
    NULL
  )

  if (is.null(out) || nrow(out) == 0) {
    return(bind_cols(meta, tibble(layout = det$layout, was_zip = was_zip,
                  reason = if (identical(det$layout, "json")) "json (batched to python)"
                           else if (det$layout %in% c("tall", "wide")) "no target codes"
                           else paste("unsupported layout:", det$layout))))
  }

  out %>%
    bind_cols(meta[rep(1, nrow(out)), ]) %>%
    mutate(across(any_of(c("payer", "plan", "setting", "label")), mrf_clean_text)) %>%
    mutate(layout = det$layout, was_zip = was_zip, reason = NA_character_,
           rate_category = "negotiated",
           payer_category = classify_payer(payer),
           payer_type = mrf_payer_type(payer_category))
}
