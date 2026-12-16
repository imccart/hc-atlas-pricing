# Meta --------------------------------------------------------------------

## Title:         HC Atlas Pricing Pipeline
## Author:        Ian McCarthy
## Date Created:  2026-02-16
## Date Edited:   2026-05-03
## Description:   Orchestrator script. Loads packages and sources all
##                processing scripts in order.


# Packages ----------------------------------------------------------------

pacman::p_load(tidyverse, data.table, duckdb, readxl, stringdist)


# Call individual code files ----------------------------------------------

source("code/code-lists.R")
source("code/helpers/payer.R")
source("code/helpers/summarize.R")
source("code/helpers/match.R")
source("code/helpers/mrf-readers.R")

source("code/1-hcris.R")
source("code/2-rand.R")
source("code/3-oria.R")
source("code/4-mrf.R")
source("code/5-payer.R")
source("code/6-dolthub.R")
source("code/7-panel.R")
source("code/8-code-panel.R")

message("Build complete.")
