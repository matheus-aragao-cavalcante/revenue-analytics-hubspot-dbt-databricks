"""Tests for deterministic synthetic HubSpot data generation and data-quality traps."""

from __future__ import annotations

from collections import defaultdict
from datetime import timedelta
from pathlib import Path

import pyarrow.parquet as pq

from ingestion.schemas import ALL_TABLES, validate_table_schema
from ingestion.synthetic import BATCH_IDS, OVERLAP_MINUTES, generate_synthetic_landing

# Natural primary keys matching docs/landing_contract.md
TABLE_PKS: dict[str, tuple[str, ...]] = {
    "owners": ("owner_id",),
    "pipeline_stages": ("pipeline_id", "stage_id"),
    "property_definitions": ("object_type", "property_name", "option_value"),
    "companies": ("company_id",),
    "contacts": ("contact_id",),
    "deals": ("deal_id",),
    "deal_stage_history": ("deal_id", "entered_at", "stage"),
    "contact_lifecycle_history": ("contact_id", "entered_at", "lifecyclestage"),
    "deal_company_associations": ("deal_id", "company_id", "type_id"),
    "deal_contact_associations": ("deal_id", "contact_id", "type_id"),
    "calls": ("call_id",),
    "meetings": ("meeting_id",),
}

EXPECTED_CALL_DISPOSITIONS: dict[str, str] = {
    "f240bbac-87c9-4f6e-bf70-924b57d47db7": "Connected",
    "a4c4c377-d246-4b32-a13b-75a56a4cd0ff": "Left live message",
    "b2cf5968-551e-4856-9783-52b3da59a7d0": "Left voicemail",
    "73a0d17f-1163-4015-bdd5-ec830791da20": "No answer",
    "9d9162e7-6cf3-4944-bf63-4dff82258764": "Busy",
    "17b47fee-58de-441e-a44c-c6300d46f273": "Wrong number",
}

EXPECTED_ANALYTICS_SOURCES: set[str] = {
    "ORGANIC_SEARCH",
    "PAID_SEARCH",
    "EMAIL_MARKETING",
    "SOCIAL_MEDIA",
    "REFERRALS",
    "OTHER_CAMPAIGNS",
    "DIRECT_TRAFFIC",
    "PAID_SOCIAL",
    "OFFLINE",
}


def test_synthetic_generator_is_deterministic_and_schema_conformant(tmp_path: Path) -> None:
    dir_a = tmp_path / "run_a"
    dir_b = tmp_path / "run_b"

    sum_a = generate_synthetic_landing(dir_a, seed=20260901, scale=0.05)
    sum_b = generate_synthetic_landing(dir_b, seed=20260901, scale=0.05)

    assert sum_a == sum_b
    assert sum_a.batches == BATCH_IDS

    for table_name in ALL_TABLES:
        files_a = sorted((dir_a / "hubspot" / table_name).glob("*.parquet"))
        files_b = sorted((dir_b / "hubspot" / table_name).glob("*.parquet"))
        assert [f.name for f in files_a] == [f.name for f in files_b]
        assert len(files_a) == 3, f"Expected 3 batch files for {table_name}, got {[f.name for f in files_a]}"
        for fa, fb in zip(files_a, files_b, strict=True):
            ta = pq.read_table(fa)
            tb = pq.read_table(fb)
            validate_table_schema(table_name, ta)
            assert ta.equals(tb), f"Non-deterministic output in {table_name}/{fa.name}"


def test_synthetic_batches_have_unique_pks_full_histories_and_realistic_overlap(tmp_path: Path) -> None:
    generate_synthetic_landing(tmp_path, seed=20260901, scale=0.15)

    # 1. Zero duplicate primary keys inside ANY single batch file of ANY table
    for table_name in ALL_TABLES:
        pk_cols = TABLE_PKS[table_name]
        for bid in BATCH_IDS:
            rows = pq.read_table(tmp_path / "hubspot" / table_name / f"{bid}.parquet").to_pylist()
            keys = [tuple(row[col] for col in pk_cols) for row in rows]
            assert len(keys) == len(set(keys)), f"Duplicate PK detected in {table_name}/{bid}.parquet"

    # 2. For every batch, every non-archived deal/contact has full history (within HubSpot caps)
    #    and archived records never get history or association rows in that batch.
    initial_deals_with_company: set[str] = set()
    initial_deals_with_contact: set[str] = set()

    for b_idx, bid in enumerate(BATCH_IDS):
        deals = pq.read_table(tmp_path / "hubspot" / "deals" / f"{bid}.parquet").to_pylist()
        deal_stage_by_id = {d["deal_id"]: d["dealstage"] for d in deals}
        active_deal_ids = {d["deal_id"] for d in deals if not d["archived"]}
        archived_deal_ids = {d["deal_id"] for d in deals if d["archived"]}

        deal_hist = pq.read_table(tmp_path / "hubspot" / "deal_stage_history" / f"{bid}.parquet").to_pylist()
        hist_by_deal: dict[str, list[dict]] = defaultdict(list)
        for row in deal_hist:
            hist_by_deal[row["deal_id"]].append(row)

        assert set(hist_by_deal.keys()) == active_deal_ids, f"Mismatch in deal_stage_history coverage for {bid}"
        assert not (set(hist_by_deal.keys()) & archived_deal_ids)
        for deal_id, entries in hist_by_deal.items():
            assert 1 <= len(entries) <= 20, f"Deal {deal_id} exceeded 20-revision cap in {bid}"
            timestamps = [e["entered_at"] for e in entries]
            assert timestamps == sorted(timestamps), f"Non-monotonic timestamps for deal {deal_id} in {bid}"
            assert len(timestamps) == len(set(timestamps)), f"Duplicate entered_at for deal {deal_id} in {bid}"
            assert entries[-1]["stage"] == deal_stage_by_id[deal_id]

        comp_assocs = pq.read_table(
            tmp_path / "hubspot" / "deal_company_associations" / f"{bid}.parquet"
        ).to_pylist()
        cont_assocs = pq.read_table(
            tmp_path / "hubspot" / "deal_contact_associations" / f"{bid}.parquet"
        ).to_pylist()
        comp_assoc_deals = {a["deal_id"] for a in comp_assocs}
        cont_assoc_deals = {a["deal_id"] for a in cont_assocs}

        assert comp_assoc_deals.issubset(active_deal_ids)
        assert cont_assoc_deals.issubset(active_deal_ids)
        if b_idx == 0:
            initial_deals_with_company = comp_assoc_deals
            initial_deals_with_contact = cont_assoc_deals
        else:
            # Every active deal from initial that had associations must have them re-landed in this batch
            assert (active_deal_ids & initial_deals_with_company).issubset(comp_assoc_deals)
            assert (active_deal_ids & initial_deals_with_contact).issubset(cont_assoc_deals)

        contacts = pq.read_table(tmp_path / "hubspot" / "contacts" / f"{bid}.parquet").to_pylist()
        contact_stage_by_id = {c["contact_id"]: c["lifecyclestage"] for c in contacts}
        active_contact_ids = {c["contact_id"] for c in contacts if not c["archived"]}
        archived_contact_ids = {c["contact_id"] for c in contacts if c["archived"]}

        contact_hist = pq.read_table(
            tmp_path / "hubspot" / "contact_lifecycle_history" / f"{bid}.parquet"
        ).to_pylist()
        hist_by_contact: dict[str, list[dict]] = defaultdict(list)
        for row in contact_hist:
            hist_by_contact[row["contact_id"]].append(row)

        assert set(hist_by_contact.keys()) == active_contact_ids, (
            f"Mismatch in contact_lifecycle_history coverage for {bid}"
        )
        assert not (set(hist_by_contact.keys()) & archived_contact_ids)
        for contact_id, entries in hist_by_contact.items():
            assert 1 <= len(entries) <= 45, f"Contact {contact_id} exceeded 45-revision cap in {bid}"
            timestamps = [e["entered_at"] for e in entries]
            assert timestamps == sorted(timestamps), f"Non-monotonic timestamps for contact {contact_id} in {bid}"
            assert len(timestamps) == len(set(timestamps)), f"Duplicate entered_at for contact {contact_id} in {bid}"
            assert entries[-1]["lifecyclestage"] == contact_stage_by_id[contact_id]

    # 3. Realistic 10-minute lookback overlap window in inc01 and inc02
    for obj, id_col in (
        ("companies", "company_id"),
        ("contacts", "contact_id"),
        ("deals", "deal_id"),
        ("calls", "call_id"),
        ("meetings", "meeting_id"),
    ):
        b0 = pq.read_table(tmp_path / "hubspot" / obj / f"{BATCH_IDS[0]}.parquet").to_pylist()
        b1 = pq.read_table(tmp_path / "hubspot" / obj / f"{BATCH_IDS[1]}.parquet").to_pylist()
        b2 = pq.read_table(tmp_path / "hubspot" / obj / f"{BATCH_IDS[2]}.parquet").to_pylist()

        wm0 = max(r["updated_at"] for r in b0 if not r["archived"])
        b0_updated_by_id = {r[id_col]: r["updated_at"] for r in b0 if not r["archived"]}
        active_b1 = [r for r in b1 if not r["archived"]]
        assert all(r["updated_at"] >= wm0 - timedelta(minutes=OVERLAP_MINUTES) for r in active_b1), (
            f"{obj}/inc01 contains active row older than 10-minute overlap window"
        )
        assert any(
            r[id_col] in b0_updated_by_id and r["updated_at"] == b0_updated_by_id[r[id_col]] for r in active_b1
        ), f"Expected unchanged overlap rows in {obj}/inc01"

        wm1 = max(r["updated_at"] for r in b1 if not r["archived"])
        b1_updated_by_id = {r[id_col]: r["updated_at"] for r in b1 if not r["archived"]}
        active_b2 = [r for r in b2 if not r["archived"]]
        assert all(r["updated_at"] >= wm1 - timedelta(minutes=OVERLAP_MINUTES) for r in active_b2), (
            f"{obj}/inc02 contains active row older than 10-minute overlap window"
        )
        assert any(
            r[id_col] in b1_updated_by_id and r["updated_at"] == b1_updated_by_id[r[id_col]] for r in active_b2
        ), f"Expected unchanged overlap rows in {obj}/inc02"


def test_synthetic_enums_domains_and_data_quality_traps(tmp_path: Path) -> None:
    generate_synthetic_landing(tmp_path, seed=20260901, scale=0.15)

    # Owners: 14 active + 1 archived with user_id=None, RFC 2606 @quillfield.example emails
    owners = pq.read_table(tmp_path / "hubspot" / "owners" / f"{BATCH_IDS[0]}.parquet").to_pylist()
    assert len(owners) == 15
    assert all(o["email"].endswith("@quillfield.example") for o in owners)
    archived_owners = [o for o in owners if o["archived"]]
    assert len(archived_owners) == 1
    assert archived_owners[0]["user_id"] is None

    # Property definitions: exact HubSpot call disposition GUIDs and hs_analytics_source enums
    prop_defs = pq.read_table(tmp_path / "hubspot" / "property_definitions" / f"{BATCH_IDS[0]}.parquet").to_pylist()
    disp_defs = {
        r["option_value"]: r["option_label"]
        for r in prop_defs
        if r["object_type"] == "calls" and r["property_name"] == "hs_call_disposition"
    }
    assert disp_defs == EXPECTED_CALL_DISPOSITIONS

    source_defs = {
        r["option_value"]
        for r in prop_defs
        if r["object_type"] == "contacts" and r["property_name"] == "hs_analytics_source"
    }
    assert source_defs == EXPECTED_ANALYTICS_SOURCES
    assert "ORGANIC_SOCIAL" not in source_defs

    # Calls use only official HubSpot disposition GUIDs
    init_calls = pq.read_table(tmp_path / "hubspot" / "calls" / f"{BATCH_IDS[0]}.parquet").to_pylist()
    assert {c["hs_call_disposition"] for c in init_calls}.issubset(EXPECTED_CALL_DISPOSITIONS.keys())

    # Companies and contacts use RFC 2606 .example domains and verified hs_analytics_source values
    init_companies = pq.read_table(tmp_path / "hubspot" / "companies" / f"{BATCH_IDS[0]}.parquet").to_pylist()
    assert all(co["domain"].endswith(".example") for co in init_companies)

    init_contacts = pq.read_table(tmp_path / "hubspot" / "contacts" / f"{BATCH_IDS[0]}.parquet").to_pylist()
    assert all(c["email"].strip().lower().endswith(".example") for c in init_contacts)
    assert {c["hs_analytics_source"] for c in init_contacts}.issubset(EXPECTED_ANALYTICS_SOURCES)
    assert "SOCIAL_MEDIA" in {c["hs_analytics_source"] for c in init_contacts}

    # Duplicate contacts by email casing/whitespace trap
    raw_emails = [c["email"] for c in init_contacts if c["email"]]
    norm_emails = [e.strip().lower() for e in raw_emails]
    assert len(set(norm_emails)) < len(norm_emails), "Expected duplicate contacts by email casing/whitespace"

    # Read all deals across the 3 batches
    all_deals: list[dict] = []
    for bid in BATCH_IDS:
        all_deals.extend(pq.read_table(tmp_path / "hubspot" / "deals" / f"{bid}.parquet").to_pylist())

    deal_counts: dict[str, int] = defaultdict(int)
    for d in all_deals:
        deal_counts[d["deal_id"]] += 1
    assert any(c >= 2 for c in deal_counts.values()), "Expected cross-batch overlap/updated deals"
    assert any(d["archived"] for d in all_deals), "Expected archived deals in incremental batches"

    # Closed-won deals must ALWAYS have non-empty closedate and positive numeric amount
    for d in all_deals:
        if d["dealstage"] in ("closedwon", "renewal_closedwon"):
            assert d["closedate"] and str(d["closedate"]).strip() != ""
            assert d["amount"] and float(str(d["amount"]).strip()) > 0

    # Deals without company association trap
    all_assocs: list[dict] = []
    for f in sorted((tmp_path / "hubspot" / "deal_company_associations").glob("*.parquet")):
        all_assocs.extend(pq.read_table(f).to_pylist())
    deals_with_company = {a["deal_id"] for a in all_assocs}
    all_deal_ids = {d["deal_id"] for d in all_deals}
    assert len(all_deal_ids - deals_with_company) > 0, "Expected deals without a company association"
