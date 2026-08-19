# Meta --------------------------------------------------------------------

## Title:         Fuzzy Hospital Name Matching
## Author:        Ian McCarthy
## Date Created:  2026-08-18
## Description:   Name-based matching of hospitals to CCNs against the HCRIS
##                spine. Lifted from 3-oria.R section 4b, which itself carried
##                the logic over from hc-atlas/5-enrich.R, so that the Oria and
##                own-archive paths share one matcher instead of three copies.

# Name preprocessing. Strips corporate suffixes, expands the usual clinical
# abbreviations, drops the big system names that prefix a local hospital, and
# finally removes generic facility words so matching turns on the distinctive
# part of the name.
preprocess_name <- function(x) {
  x %>%
    tolower() %>%
    str_replace_all("\\(.*?\\)", "") %>%
    str_replace_all("\\b(inc|llc|corp|corporation|ltd|lp|co)\\b\\.?", "") %>%
    str_replace_all("\\b(hshs|ssm|hca|banner|ascension|commonspirit|advocate|mercy|trinity|christus|providence|dignity|sutter|intermountain|kaiser|tenet|community health|lifepoint|universal health|prime healthcare|ardent|quorum)\\b", "") %>%
    str_replace_all("\\bst\\.?\\b", "saint") %>%
    str_replace_all("\\bmt\\.?\\b", "mount") %>%
    str_replace_all("\\bgen\\.?\\b", "general") %>%
    str_replace_all("\\bhosp\\.?\\b", "hospital") %>%
    str_replace_all("\\bmed\\.?\\b", "medical") %>%
    str_replace_all("\\bctr\\.?\\b", "center") %>%
    str_replace_all("\\breg\\.?\\b", "regional") %>%
    str_replace_all("\\bmem\\.?\\b", "memorial") %>%
    str_replace_all("\\buniv\\.?\\b", "university") %>%
    str_replace_all("\\bhlth\\.?\\b", "health") %>%
    str_replace_all("\\bmedical center\\b", "hospital") %>%
    str_replace_all("\\bhealth system\\b", "hospital") %>%
    str_replace_all("[^a-z0-9 ]", "") %>%
    # Strip generic facility terms so matching focuses on distinctive words
    str_replace_all("\\b(hospital|medical|center|memorial|regional|general|community|health|healthcare|system|authority|district|county)\\b", "") %>%
    str_squish()
}

jaccard_words <- function(a, b) {
  wa <- str_split(a, "\\s+")[[1]]
  wb <- str_split(b, "\\s+")[[1]]
  if (length(wa) == 0 || length(wb) == 0) return(0)
  length(intersect(wa, wb)) / length(union(wa, wb))
}

# The match target: HCRIS acute hospitals, most recent name per CCN.
hcris_reference <- function(path = "data/output/hcris-panel.csv") {
  fread(path) %>%
    as_tibble() %>%
    mutate(ccn = as.character(ccn)) %>%
    filter(acute == TRUE, !is.na(year)) %>%
    arrange(ccn, desc(year)) %>%
    distinct(ccn, .keep_all = TRUE) %>%
    select(ccn, ref_name = name, ref_city = city, ref_state = state) %>%
    mutate(clean_name = preprocess_name(ref_name),
           clean_city = tolower(trimws(ref_city)))
}

# `cand` needs id, name, city and state. Returns one row per matched id with
# the CCN, the score and which pass found it.
#
# Two passes, both blocked on state so a name never matches across the country.
# Pass 1 is Jaro-Winkler, loose within a city and strict when only the state is
# known. Pass 2 is word Jaccard within a city, which catches reorderings and
# extra words that Jaro-Winkler penalizes on character position.
fuzzy_match_ccn <- function(cand, ref) {
  cand <- cand %>%
    mutate(clean_name = preprocess_name(name),
           clean_city = tolower(trimws(city)))

  results <- list()

  for (st in unique(cand$state)) {
    cand_st <- cand %>% filter(state == st)
    ref_st  <- ref %>% filter(ref_state == st)
    if (nrow(cand_st) == 0 || nrow(ref_st) == 0) next

    for (i in seq_len(nrow(cand_st))) {
      ref_city <- ref_st %>% filter(clean_city == cand_st$clean_city[i])
      if (nrow(ref_city) > 0) {
        scores <- 1 - stringdist(cand_st$clean_name[i], ref_city$clean_name, method = "jw")
        best <- which.max(scores)
        if (scores[best] >= 0.85) {
          results[[length(results) + 1]] <- tibble(
            id = cand_st$id[i], ccn = ref_city$ccn[best],
            score = scores[best], strategy = "jw_state_city")
          next
        }
      }
      scores <- 1 - stringdist(cand_st$clean_name[i], ref_st$clean_name, method = "jw")
      best <- which.max(scores)
      if (scores[best] >= 0.92) {
        results[[length(results) + 1]] <- tibble(
          id = cand_st$id[i], ccn = ref_st$ccn[best],
          score = scores[best], strategy = "jw_state_only")
      }
    }
  }

  matched_ids <- if (length(results) == 0) character(0) else bind_rows(results)$id
  still <- cand %>% filter(!id %in% matched_ids)

  for (st in unique(still$state)) {
    cand_st <- still %>% filter(state == st)
    ref_st  <- ref %>% filter(ref_state == st)
    if (nrow(cand_st) == 0 || nrow(ref_st) == 0) next

    for (i in seq_len(nrow(cand_st))) {
      ref_city <- ref_st %>% filter(clean_city == cand_st$clean_city[i])
      if (nrow(ref_city) > 0) {
        scores <- map_dbl(ref_city$clean_name, ~ jaccard_words(cand_st$clean_name[i], .x))
        best <- which.max(scores)
        if (scores[best] >= 0.75) {
          results[[length(results) + 1]] <- tibble(
            id = cand_st$id[i], ccn = ref_city$ccn[best],
            score = scores[best], strategy = "jaccard_state_city")
        }
      }
    }
  }

  if (length(results) == 0) return(tibble(id = character(0), ccn = character(0),
                                          score = numeric(0), strategy = character(0)))

  bind_rows(results) %>%
    group_by(id) %>%
    slice_max(score, n = 1, with_ties = FALSE) %>%
    ungroup()
}
