"""Extract negotiated rates for target codes from JSON machine-readable files.

Called from R (code/helpers/mrf-readers.R) rather than run by hand. R owns the
pipeline; this handles only the JSON branch, because R's jsonlite takes about
thirteen times longer on the same file (326s vs 25s on a 37 MB posting with
336,354 entries). Uses only the standard library, so there is nothing to
install on either side.

Usage:
    python mrf_json.py <codes.csv> <manifest.csv> <rates_out.csv> <status_out.csv>

codes.csv     code,code_type,label      -- written by R from code-lists.R, so
                                           the target list has one definition
manifest.csv  ccn,path
rates_out.csv ccn,code,code_type,label,setting,payer,plan,
              standard_charge,methodology_normalized
status_out.csv ccn,path,status,n_entries,n_rows,seconds

Structure of a CMS JSON posting, confirmed against files in the archive:
    standard_charge_information[]
      code_information[]     {code, type}
      standard_charges[]
        setting
        payers_information[] {payer_name, plan_name,
                              standard_charge_dollar, methodology}
"""

import csv
import gzip
import io
import json
import os
import sys
import time
import zipfile

csv.field_size_limit(1 << 31 - 1)


def load_targets(path):
    """Return {(code_type, code): label} from the list R exported."""
    out = {}
    with open(path, newline="", encoding="utf-8-sig") as fh:
        for row in csv.DictReader(fh):
            out[(row["code_type"], row["code"])] = row["label"]
    return out


def norm_type(raw):
    t = (raw or "").strip().upper()
    if t == "MS-DRG":
        return "MS-DRG"
    if t in ("CPT", "HCPCS"):
        return "CPT/HCPCS"
    return None


def norm_code(code_type, raw):
    """MS-DRGs are posted with and without leading zeros ('001' vs '1')."""
    c = str(raw or "").strip()
    if not c:
        return None
    if code_type == "MS-DRG":
        try:
            return str(int(c))
        except ValueError:
            return None
    return c


def read_json_bytes(path):
    """Return decoded text. The gz may wrap a ZIP; the file extension in the
    archive comes from the URL and routinely lies, so sniff the magic bytes."""
    with gzip.open(path, "rb") as fh:
        head = fh.read(4)
        rest = fh.read()
    body = head + rest
    if head[:4] == b"PK\x03\x04":
        with zipfile.ZipFile(io.BytesIO(body)) as z:
            members = [m for m in z.infolist()
                       if not m.filename.startswith(("_rels", "docProps", "xl/", "word/", "["))]
            if not members:
                raise ValueError("zip has no data member")
            biggest = max(members, key=lambda m: m.file_size)
            body = z.read(biggest)
    return body.decode("utf-8-sig", errors="replace")


def first_scalar(value):
    """Identity fields arrive as a bare value, a list, or a list of dicts."""
    if value is None:
        return None
    if isinstance(value, (str, int, float)):
        return str(value).strip() or None
    if isinstance(value, list) and value:
        return first_scalar(value[0])
    if isinstance(value, dict):
        for key in ("name", "value", "npi"):
            if key in value:
                return first_scalar(value[key])
    return None


def identity(doc):
    """What the posting says it is. type_2_npi is the organizational NPI and
    crosswalks straight to a CCN, so it is the most useful field here."""
    return {
        "hospital_name": first_scalar(doc.get("hospital_name")),
        "npi": first_scalar(doc.get("type_2_npi") or doc.get("npi")),
        "address": first_scalar(doc.get("hospital_address")
                                or doc.get("location_name")
                                or doc.get("hospital_location")),
        "last_updated_on": first_scalar(doc.get("last_updated_on")),
        "version": first_scalar(doc.get("version")),
    }


def extract(path, targets):
    text = read_json_bytes(path)
    doc = json.loads(text)
    entries = doc.get("standard_charge_information") or []
    meta = identity(doc)

    rows = []
    for entry in entries:
        hits = []
        for ci in entry.get("code_information") or []:
            ct = norm_type(ci.get("type"))
            if not ct:
                continue
            cd = norm_code(ct, ci.get("code"))
            if cd is not None and (ct, cd) in targets:
                hits.append((cd, ct, targets[(ct, cd)]))
        if not hits:
            continue

        for sc in entry.get("standard_charges") or []:
            setting = sc.get("setting")
            for pi in sc.get("payers_information") or []:
                amount = pi.get("standard_charge_dollar")
                if amount in (None, ""):
                    continue
                try:
                    amount = float(amount)
                except (TypeError, ValueError):
                    continue
                if amount <= 0:
                    continue
                method = (pi.get("methodology") or "").strip().lower()
                for cd, ct, label in hits:
                    rows.append((cd, ct, label, setting,
                                 pi.get("payer_name"), pi.get("plan_name"),
                                 amount, method))

    # A posting can repeat the same payer block across charge entries, which
    # inflates counts without adding information.
    return len(entries), list(dict.fromkeys(rows)), meta


def main():
    codes_path, manifest_path, rates_path, status_path, meta_path = sys.argv[1:6]
    targets = load_targets(codes_path)

    with open(manifest_path, newline="", encoding="utf-8-sig") as fh:
        jobs = list(csv.DictReader(fh))

    rates_fh = open(rates_path, "w", newline="", encoding="utf-8")
    status_fh = open(status_path, "w", newline="", encoding="utf-8")
    meta_fh = open(meta_path, "w", newline="", encoding="utf-8")
    rates = csv.writer(rates_fh)
    status = csv.writer(status_fh)
    meta_w = csv.writer(meta_fh)
    rates.writerow(["ccn", "code", "code_type", "label", "setting",
                    "payer", "plan", "standard_charge", "methodology_normalized"])
    status.writerow(["ccn", "path", "status", "n_entries", "n_rows", "seconds"])
    meta_w.writerow(["ccn", "hospital_name", "npi", "address",
                     "last_updated_on", "version"])

    for i, job in enumerate(jobs, 1):
        ccn, path = job["ccn"], job["path"]
        t0 = time.time()
        try:
            n_entries, rows, meta = extract(path, targets)
            for r in rows:
                rates.writerow([ccn, *r])
            meta_w.writerow([ccn, meta["hospital_name"], meta["npi"], meta["address"],
                             meta["last_updated_on"], meta["version"]])
            state, n_rows = ("ok" if rows else "no target codes"), len(rows)
        except Exception as exc:                      # noqa: BLE001 - status is data
            n_entries, n_rows, state = 0, 0, f"{type(exc).__name__}: {exc}"[:200]
        elapsed = time.time() - t0
        status.writerow([ccn, path, state, n_entries, n_rows, round(elapsed, 1)])

        if i % 25 == 0:
            rates_fh.flush(); status_fh.flush(); meta_fh.flush()
            print(f"  {i}/{len(jobs)}", file=sys.stderr, flush=True)

    rates_fh.close()
    status_fh.close()
    meta_fh.close()
    print(f"done: {len(jobs)} files", file=sys.stderr)


if __name__ == "__main__":
    main()
