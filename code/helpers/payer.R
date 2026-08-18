# Meta --------------------------------------------------------------------

## Title:         Payer Harmonization
## Author:        Ian McCarthy
## Date Created:  2026-08-17
## Description:   Maps raw MRF payer strings to a small set of payer categories.
##                Shared by 3-oria.R (Trilliant Oria) and 4-mrf.R (own archive)
##                so the two sources classify payers identically.

# Payer classification ------------------------------------------------------

classify_payer <- function(payer_name) {
  # Strip escaped quotes (e.g., ""Aetna"" -> Aetna)
  clean <- str_replace_all(payer_name, '"+', "")
  payer_upper <- toupper(trimws(clean))
  case_when(
    is.na(payer_name) | payer_upper == "" ~ NA_character_,
    str_detect(payer_upper, "BLUE\\s*CROSS|BLUE\\s*SHIELD|BCBS|ANTHEM|CAREFIRST|HIGHMARK|PREMERA|REGENCE|WELLMARK|HORIZON|INDEPENDENCE|EXCELLUS|EMPIRE") ~ "BCBS",
    str_detect(payer_upper, "UNITED\\s*HEALTH|^UNITED$|UHC|OPTUM|UHCSR|UNITED\\s*BEHAVIORAL") ~ "UHC",
    str_detect(payer_upper, "AETNA|CVS\\s*HEALTH") ~ "Aetna",
    str_detect(payer_upper, "CIGNA|EVERNORTH") ~ "Cigna",
    str_detect(payer_upper, "HUMANA|BRAVO\\s*HEALTH") ~ "Humana",
    str_detect(payer_upper, "KAISER") ~ "Kaiser",
    str_detect(payer_upper, "CENTENE|WELLCARE|AMBETTER|HEALTH\\s*NET|FIDELIS|PEACH\\s*STATE|SUNSHINE\\s*HEALTH|AMERIGROUP") ~ "Centene",
    str_detect(payer_upper, "MOLINA") ~ "Molina",
    str_detect(payer_upper, "MULTIPLAN") ~ "MultiPlan",
    str_detect(payer_upper, "BRIGHT\\s*HEALTH") ~ "Bright Health",
    str_detect(payer_upper, "HARVARD\\s*PILGRIM") ~ "Harvard Pilgrim",
    str_detect(payer_upper, "SELECT\\s*HEALTH") ~ "Select Health",
    str_detect(payer_upper, "HEALTHFIRST") ~ "Healthfirst",
    str_detect(payer_upper, "EMBLEM") ~ "EmblemHealth",
    str_detect(payer_upper, "MEDICARE\\s*ADV|MA-PD|MAPD") ~ "Medicare Advantage",
    str_detect(payer_upper, "MEDICAID|MEDI-CAL|CHIP") ~ "Medicaid MCO",
    str_detect(payer_upper, "MEDICARE") ~ "Medicare",
    str_detect(payer_upper, "TRICARE") ~ "Tricare",
    TRUE ~ "Other"
  )
}

# Commercial categories -----------------------------------------------------
# The payer_category values that count as commercial for the hospital-level
# summary. Excludes Medicaid MCO, Medicare, Medicare Advantage, and Tricare.

commercial_cats <- c("BCBS", "UHC", "Aetna", "Cigna", "Humana",
                     "Kaiser", "Centene", "Molina", "MultiPlan",
                     "Bright Health", "Harvard Pilgrim", "Select Health",
                     "Healthfirst", "EmblemHealth", "Other")
