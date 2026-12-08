"""Re-store the payer rate data as a queryable, normalized set of tables.

Same rows, same information, no aggregation and no filtering. Two columns that
repeat on every rate row are replaced by integer keys into small dimensions:

  groups   group_id, npi_set_hash                      one row per provider group
  files    file_id_int, file_id, reporting_entity_name,
           reporting_entity_type, last_updated_on, month
  prices   every rate row, carrying group_id and file_id_int
  members  group_id, npi, tin_type, tin_value, business_name, deduplicated
  allowed  the allowed-amount rows, carrying file_id_int

Sort order is preserved, which is what lets a query filtered on a code skip
most of the data: consolidate.py wrote the rates ordered by billing_code_type,
billing_code, npi_set_hash. The price table is copied one source part at a
time and written as a directory of parts. A single copy over a whole payer has
to buffer every row to keep insertion order, which on Anthem ran 9.5 hours and
then died at an 11 GiB allocation.
"""
import duckdb, glob, os, sys, time

EXTRACT = r"D:\temp-research-data\payer-mrf\extract"
OUT = r"D:\temp-research-data\payer-mrf\db"
TMP = r"D:\temp-research-data\payer-mrf\duckdb-tmp\db"
ONLY = sys.argv[1] if len(sys.argv) > 1 else None

os.makedirs(OUT, exist_ok=True)
os.makedirs(TMP, exist_ok=True)


def size_mb(pattern):
    return sum(os.path.getsize(f) for f in glob.glob(pattern)) / 1e6


for payer in sorted(os.listdir(EXTRACT)):
    if ONLY and payer != ONLY:
        continue
    for month in sorted(os.listdir(os.path.join(EXTRACT, payer))):
        d = os.path.join(EXTRACT, payer, month)
        rates = os.path.join(d, "rates", "*.parquet").replace("\\", "/")
        provs = os.path.join(d, "providers", "*.parquet").replace("\\", "/")
        allow = os.path.join(d, "allowed", "*.parquet").replace("\\", "/")
        if not glob.glob(rates):
            continue
        stem = os.path.join(OUT, f"{payer}_{month}").replace("\\", "/")
        if glob.glob(f"{stem}_prices/*.parquet"):
            print(f"{payer:<22} already done", flush=True)
            continue

        before = size_mb(rates) + size_mb(provs) + size_mb(allow)
        con = duckdb.connect()
        con.execute("set threads=4")
        con.execute("set memory_limit='12GB'")
        con.execute(f"set temp_directory='{TMP.replace(chr(92), '/')}'")
        t0 = time.time()
        try:
            has_p = bool(glob.glob(provs))
            has_a = bool(glob.glob(allow))

            src = f"select npi_set_hash from read_parquet('{rates}')"
            if has_p:
                src += f" union select npi_set_hash from read_parquet('{provs}')"
            con.execute(f"""create table groups as
                select row_number() over (order by npi_set_hash)::int as group_id, npi_set_hash
                from (select distinct npi_set_hash from ({src}) where npi_set_hash is not null)""")

            fsrc = (f"select file_id, reporting_entity_name, reporting_entity_type, "
                    f"last_updated_on, month from read_parquet('{rates}')")
            if has_a:
                fsrc += (f" union select file_id, reporting_entity_name, null, "
                         f"last_updated_on, month from read_parquet('{allow}')")
            con.execute(f"""create table files as
                select row_number() over (order by file_id)::int as file_key, *
                from (select distinct * from ({fsrc}))""")

            con.execute(f"copy groups to '{stem}_groups.parquet' (format parquet, compression zstd)")
            con.execute(f"copy files  to '{stem}_files.parquet'  (format parquet, compression zstd)")

            # One copy per source part. A single ordered copy over the whole
            # payer has to buffer to keep insertion order, which cost Anthem
            # 9.5 hours and then ran out of memory at 11 GiB. Each source part
            # is already sorted by code then group, and consolidate.py wrote
            # the parts in order, so per-part copies keep the ordering that
            # makes a code-filtered query skip most of the data, at bounded
            # memory.
            pdir = f"{stem}_prices"
            os.makedirs(pdir, exist_ok=True)
            parts = sorted(glob.glob(os.path.join(d, "rates", "*.parquet")))
            for i, part in enumerate(parts):
                con.execute(f"""copy (
                    select g.group_id, f.file_key,
                      r.billing_code_type, r.billing_code, r.billing_code_type_version,
                      r.code_name, r.negotiation_arrangement, r.provider_group_id,
                      r.negotiated_type, r.negotiated_rate, r.billing_class,
                      r.service_codes, r.billing_code_modifiers, r.expiration_date,
                      r.additional_information
                    from read_parquet('{part.replace(chr(92), '/')}') r
                    left join groups g using (npi_set_hash)
                    left join files f on f.file_id = r.file_id
                    ) to '{pdir}/part-{i:05d}.parquet' (format parquet, compression zstd)""")

            if has_p:
                con.execute(f"""copy (
                    select distinct g.group_id, p.npi, p.tin_type, p.tin_value, p.business_name
                    from read_parquet('{provs}') p join groups g using (npi_set_hash)
                    ) to '{stem}_members.parquet' (format parquet, compression zstd)""")
            if has_a:
                con.execute(f"""copy (
                    select f.file_key, a.billing_code_type, a.billing_code, a.code_name,
                      a.tin_type, a.tin_value, a.npi, a.billing_class, a.service_codes,
                      a.billing_code_modifiers, a.billed_charge, a.allowed_amount
                    from read_parquet('{allow}') a left join files f on f.file_id = a.file_id
                    ) to '{stem}_allowed.parquet' (format parquet, compression zstd)""")

            counts = {"prices": con.execute(
                f"select count(*) from read_parquet('{pdir}/*.parquet')").fetchone()[0]}
            for k in ("groups", "files", "members", "allowed"):
                fp = f"{stem}_{k}.parquet"
                if os.path.exists(fp):
                    counts[k] = con.execute(f"select count(*) from read_parquet('{fp}')").fetchone()[0]
            after = size_mb(f"{stem}_*.parquet") + size_mb(f"{pdir}/*.parquet")
            print(f"{payer:<22} {month}  " +
                  "  ".join(f"{k} {v:,}" for k, v in counts.items()) +
                  f"   {before:,.0f} MB -> {after:,.0f} MB  ({after/before:.0%})  {time.time()-t0:.0f}s",
                  flush=True)
        except Exception as e:                               # noqa: BLE001
            print(f"{payer:<22} FAILED after {time.time()-t0:.0f}s: {e}", flush=True)
            for f in glob.glob(f"{stem}_*.parquet") + glob.glob(f"{stem}_prices/*.parquet"):
                os.remove(f)
        finally:
            con.close()

print("done.", flush=True)
