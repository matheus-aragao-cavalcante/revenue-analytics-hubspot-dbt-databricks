"""Deterministic synthetic HubSpot CRM data generator for Quillfield Software.

Generates 24 months of realistic fictional B2B SaaS CRM data (2025-01-01 through 2026-12-06)
across 3 landing batches (1 initial + 2 incremental) shaped identically to live ``extract.py``
output:
- Zero duplicate primary keys within any single Parquet batch file.
- Realistic 10-minute lookback overlap re-extraction rows in incremental batches.
- Full ``dealstage`` history (capped at 20 revisions) and current deal associations re-landed
  for every non-archived deal in each batch.
- Full ``lifecyclestage`` history (capped at 45 revisions) re-landed for every non-archived
  contact in each batch.
- Archived / soft-deleted sweep records excluded from history and association batch reads.
- Deliberate HubSpot data-quality traps (stringified numbers/dates, empty strings, email casing
  duplicates, deals without companies, backward/re-opened stage moves, slipped close dates,
  owner reassignments).

All entities, people, companies, domains (RFC 2606 ``.example``), and figures are 100% synthetic
and fictional.
"""

from __future__ import annotations

import math
import random
import shutil
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

from ingestion.config import SOURCE_NAME
from ingestion.landing import LocalLanding
from ingestion.schemas import (
    ALL_TABLES,
    ASSOC_DEAL_TO_COMPANY_PRIMARY,
    ASSOC_DEAL_TO_COMPANY_UNLABELED,
    ASSOC_DEAL_TO_CONTACT,
    format_iso_z,
    records_to_table,
    to_ms_epoch,
)

# Fixed reference timeline so every run with the same seed is 100% deterministic.
WINDOW_START = datetime(2025, 1, 1, 0, 0, 0)
BATCH_1_AT = datetime(2026, 11, 30, 23, 59, 59)
BATCH_2_AT = datetime(2026, 12, 3, 18, 0, 0)
BATCH_3_AT = datetime(2026, 12, 6, 18, 0, 0)

OVERLAP_MINUTES = 10
DEAL_HISTORY_CAP = 20
CONTACT_HISTORY_CAP = 45

BATCH_IDS = (
    "20261130T235959Z_initial",
    "20261203T180000Z_inc01",
    "20261206T180000Z_inc02",
)

# 14 active reps across 3 teams + 1 archived rep (user_id=None per HubSpot behavior).
OWNERS_SPEC: tuple[dict[str, Any], ...] = (
    # SMB team (6 active reps)
    {"id": "101", "first": "Camila", "last": "Rocha", "user_id": 5001, "team_id": "team_smb", "team": "SMB"},
    {"id": "102", "first": "Diego", "last": "Morales", "user_id": 5002, "team_id": "team_smb", "team": "SMB"},
    {"id": "103", "first": "Sofia", "last": "Paredes", "user_id": 5003, "team_id": "team_smb", "team": "SMB"},
    {"id": "104", "first": "Lucas", "last": "Ferreira", "user_id": 5004, "team_id": "team_smb", "team": "SMB"},
    {"id": "105", "first": "Valentina", "last": "Ruiz", "user_id": 5005, "team_id": "team_smb", "team": "SMB"},
    {"id": "106", "first": "Rafael", "last": "Mendes", "user_id": 5006, "team_id": "team_smb", "team": "SMB"},
    # Mid-Market team (5 active reps)
    {
        "id": "107",
        "first": "Gabriela",
        "last": "Torres",
        "user_id": 5007,
        "team_id": "team_mm",
        "team": "Mid-Market",
    },
    {"id": "108", "first": "Mateo", "last": "Vargas", "user_id": 5008, "team_id": "team_mm", "team": "Mid-Market"},
    {
        "id": "109",
        "first": "Isabella",
        "last": "Duarte",
        "user_id": 5009,
        "team_id": "team_mm",
        "team": "Mid-Market",
    },
    {
        "id": "110",
        "first": "Andres",
        "last": "Castillo",
        "user_id": 5010,
        "team_id": "team_mm",
        "team": "Mid-Market",
    },
    {"id": "111", "first": "Fernanda", "last": "Lima", "user_id": 5011, "team_id": "team_mm", "team": "Mid-Market"},
    # Expansion team (3 active reps)
    {
        "id": "112",
        "first": "Juliana",
        "last": "Nogueira",
        "user_id": 5012,
        "team_id": "team_exp",
        "team": "Expansion",
    },
    {
        "id": "113",
        "first": "Santiago",
        "last": "Herrera",
        "user_id": 5013,
        "team_id": "team_exp",
        "team": "Expansion",
    },
    {"id": "114", "first": "Mariana", "last": "Costa", "user_id": 5014, "team_id": "team_exp", "team": "Expansion"},
    # Archived former rep (archived owners have userId = null in HubSpot)
    {
        "id": "115",
        "first": "Ricardo",
        "last": "Almeida",
        "user_id": None,
        "team_id": "team_smb",
        "team": "SMB",
        "archived": True,
    },
)

SMB_OWNER_IDS = tuple(o["id"] for o in OWNERS_SPEC if o["team"] == "SMB" and not o.get("archived"))
MM_OWNER_IDS = tuple(o["id"] for o in OWNERS_SPEC if o["team"] == "Mid-Market" and not o.get("archived"))
EXP_OWNER_IDS = tuple(o["id"] for o in OWNERS_SPEC if o["team"] == "Expansion" and not o.get("archived"))
ACTIVE_OWNER_IDS = SMB_OWNER_IDS + MM_OWNER_IDS + EXP_OWNER_IDS

PIPELINES_SPEC: tuple[dict[str, Any], ...] = (
    {
        "pipeline_id": "default",
        "pipeline_label": "New Business",
        "pipeline_display_order": 0,
        "stages": [
            ("appointmentscheduled", "Appointment Scheduled", 0, Decimal("0.20"), False, False),
            ("qualifiedtobuy", "Qualified to Buy", 1, Decimal("0.40"), False, False),
            ("presentationscheduled", "Presentation Scheduled", 2, Decimal("0.60"), False, False),
            ("decisionmakerboughtin", "Decision Maker Bought-In", 3, Decimal("0.80"), False, False),
            ("contractsent", "Contract Sent", 4, Decimal("0.90"), False, False),
            ("closedwon", "Closed Won", 5, Decimal("1.00"), True, True),
            ("closedlost", "Closed Lost", 6, Decimal("0.00"), True, False),
        ],
    },
    {
        "pipeline_id": "renewals_expansion",
        "pipeline_label": "Renewals & Expansion",
        "pipeline_display_order": 1,
        "stages": [
            ("renewal_upcoming", "Renewal Upcoming", 0, Decimal("0.30"), False, False),
            ("expansion_discovery", "Expansion Discovery", 1, Decimal("0.50"), False, False),
            ("proposal_shared", "Proposal Shared", 2, Decimal("0.75"), False, False),
            ("renewal_negotiation", "Negotiation & Legal", 3, Decimal("0.90"), False, False),
            ("renewal_closedwon", "Closed Won (Renewal)", 4, Decimal("1.00"), True, True),
            ("renewal_closedlost", "Churned / Closed Lost", 5, Decimal("0.00"), True, False),
        ],
    },
)

NEW_BIZ_OPEN_STAGES = (
    "appointmentscheduled",
    "qualifiedtobuy",
    "presentationscheduled",
    "decisionmakerboughtin",
    "contractsent",
)
EXP_OPEN_STAGES = (
    "renewal_upcoming",
    "expansion_discovery",
    "proposal_shared",
    "renewal_negotiation",
)

LIFECYCLE_STAGES = (
    "subscriber",
    "lead",
    "marketingqualifiedlead",
    "salesqualifiedlead",
    "opportunity",
    "customer",
    "evangelist",
    "other",
)
LIFECYCLE_PROGRESSION = (
    "subscriber",
    "lead",
    "marketingqualifiedlead",
    "salesqualifiedlead",
    "opportunity",
    "customer",
)

# Verified HubSpot internal hs_analytics_source enum values (AI Referrals internal enum is
# unverified and therefore omitted from synthetic data; live extraction reads it from the API).
ANALYTICS_SOURCES: tuple[tuple[str, str, float], ...] = (
    ("ORGANIC_SEARCH", "Organic search", 0.28),
    ("PAID_SEARCH", "Paid search", 0.19),
    ("REFERRALS", "Referrals", 0.14),
    ("DIRECT_TRAFFIC", "Direct traffic", 0.12),
    ("EMAIL_MARKETING", "Email marketing", 0.10),
    ("SOCIAL_MEDIA", "Organic social", 0.07),
    ("PAID_SOCIAL", "Paid social", 0.05),
    ("OTHER_CAMPAIGNS", "Other campaigns", 0.03),
    ("OFFLINE", "Offline sources", 0.02),
)

LEAD_STATUSES = (
    "NEW",
    "OPEN",
    "IN_PROGRESS",
    "OPEN_DEAL",
    "UNQUALIFIED",
    "ATTEMPTED_TO_CONTACT",
    "CONNECTED",
    "BAD_TIMING",
)

# Official HubSpot hs_call_disposition GUIDs.
CALL_DISPOSITIONS: tuple[tuple[str, str, float], ...] = (
    ("f240bbac-87c9-4f6e-bf70-924b57d47db7", "Connected", 0.42),
    ("a4c4c377-d246-4b32-a13b-75a56a4cd0ff", "Left live message", 0.10),
    ("b2cf5968-551e-4856-9783-52b3da59a7d0", "Left voicemail", 0.20),
    ("73a0d17f-1163-4015-bdd5-ec830791da20", "No answer", 0.19),
    ("9d9162e7-6cf3-4944-bf63-4dff82258764", "Busy", 0.06),
    ("17b47fee-58de-441e-a44c-c6300d46f273", "Wrong number", 0.03),
)

MEETING_OUTCOMES: tuple[tuple[str, float], ...] = (
    ("COMPLETED", 0.72),
    ("SCHEDULED", 0.10),
    ("RESCHEDULED", 0.08),
    ("NO_SHOW", 0.06),
    ("CANCELED", 0.04),
)

LATAM_COUNTRIES: tuple[tuple[str, tuple[str, ...], float], ...] = (
    ("Brazil", ("Sao Paulo", "Campinas", "Curitiba", "Belo Horizonte", "Porto Alegre", "Recife"), 0.38),
    ("Mexico", ("Mexico City", "Monterrey", "Guadalajara", "Queretaro"), 0.24),
    ("Colombia", ("Bogota", "Medellin", "Cali", "Barranquilla"), 0.14),
    ("Chile", ("Santiago", "Valparaiso", "Concepcion"), 0.10),
    ("Argentina", ("Buenos Aires", "Cordoba", "Rosario"), 0.07),
    ("Peru", ("Lima", "Arequipa"), 0.05),
    ("Uruguay", ("Montevideo",), 0.02),
)

INDUSTRIES = (
    "HVAC & Refrigeration",
    "Solar Energy Installation",
    "Electrical Contracting",
    "Plumbing & Water Systems",
    "Telecom Field Services",
    "Facility Maintenance",
    "Elevator & Lift Services",
    "Commercial Pest Control",
    "Security Systems Integration",
    "Industrial Equipment Service",
)

COMPANY_PREFIXES = (
    "Andina", "Solis", "Vento", "Norte", "Sul", "Tecno", "Clima", "Fluxo", "Alianza", "Brisa",
    "Cima", "Delta", "Eixo", "Forte", "Gama", "Horizonte", "Litoral", "Macro", "Nova", "Optima",
    "Pampa", "Prisma", "Rede", "Serra", "Terra", "Uniao", "Verde", "Zeta", "Boreal", "Cobra",
)
COMPANY_SUFFIXES = (
    "Servicos", "Engenharia", "Tecnica", "Instalacoes", "Manutencao", "Sistemas",
    "Campo", "Operacoes", "Climatizacao", "Energia", "Redes", "Solucoes",
)

FIRST_NAMES = (
    "Ana", "Bruno", "Carla", "Daniel", "Elena", "Felipe", "Giovanna", "Hugo", "Ines", "Joao",
    "Karina", "Leonardo", "Marcela", "Nicolas", "Olivia", "Pedro", "Renata", "Sergio", "Tatiana",
    "Vitor", "Adriana", "Bernardo", "Camilo", "Diana", "Esteban", "Fabiana", "Gustavo", "Helena",
    "Ivan", "Jessica", "Leticia", "Marcos", "Natalia", "Oscar", "Paula", "Rodrigo", "Silvia", "Tomas",
)
LAST_NAMES = (
    "Silva", "Santos", "Oliveira", "Souza", "Pereira", "Gomez", "Rodriguez", "Lopez", "Martinez",
    "Gonzalez", "Perez", "Sanchez", "Ramirez", "Cruz", "Flores", "Rojas", "Mendoza", "Ortiz",
    "Navarro", "Medina", "Aguilar", "Castro", "Vega", "Reyes", "Pinto", "Moraes", "Teixeira", "Cardoso",
)
JOB_TITLES = (
    "Operations Manager", "Field Service Director", "Head of Maintenance", "VP of Operations",
    "General Manager", "Dispatch Coordinator", "IT Manager", "Owner / Founder",
    "Regional Service Lead", "Finance & Ops Lead",
)
CLOSED_LOST_REASONS = (
    "Budget constraints", "Chose competitor", "Timing / deferred project",
    "Missing ERP integration", "No decision / ghosted", "Internal tool preferred",
)


@dataclass(frozen=True)
class SynthSummary:
    """Summary returned by ``generate_synthetic_landing``."""

    seed: int
    scale: float
    batches: tuple[str, ...]
    row_counts: dict[str, int]
    files_written: int


def _weighted_choice(rng: random.Random, items: Sequence[tuple[Any, float]]) -> Any:
    total = sum(w for _, w in items)
    r = rng.random() * total
    acc = 0.0
    for val, w in items:
        acc += w
        if r <= acc:
            return val
    return items[-1][0]


def _sample_created_timestamp(rng: random.Random, start: datetime, end: datetime) -> datetime:
    """Sample a timestamp with realistic SaaS growth + subtle Q4 seasonality."""
    span_days = max(1, (end - start).days)
    # Power-law tilt toward later months reflects ~40% YoY growth across 24 months.
    u = rng.random() ** 0.82
    day_offset = int(u * span_days)
    dt = start + timedelta(days=day_offset)
    # Mild Q4 push: shift ~12% of mid-year samples slightly forward into Oct-Nov.
    if dt.month in (6, 7) and rng.random() < 0.12 and (end - dt).days > 110:
        dt = dt + timedelta(days=rng.randint(85, 115))
        if dt > end:
            dt = end - timedelta(days=rng.randint(1, 5))
    seconds = rng.randint(8 * 3600, 19 * 3600)
    return datetime(dt.year, dt.month, dt.day) + timedelta(seconds=seconds)


def _format_hubspot_date_prop(rng: random.Random, dt: datetime, *, allow_ms_trap: bool = True) -> str:
    """Emit HubSpot property timestamps mostly as ISO-8601 Z, with occasional ms-epoch strings."""
    if allow_ms_trap and rng.random() < 0.03:
        return str(to_ms_epoch(dt))
    return format_iso_z(dt)


def _lead_status_for_stage(rng: random.Random, stage: str) -> str:
    return {
        "subscriber": "NEW",
        "lead": rng.choice(("NEW", "OPEN", "ATTEMPTED_TO_CONTACT")),
        "marketingqualifiedlead": rng.choice(("OPEN", "IN_PROGRESS", "CONNECTED")),
        "salesqualifiedlead": rng.choice(("IN_PROGRESS", "CONNECTED", "OPEN_DEAL")),
        "opportunity": "OPEN_DEAL",
        "customer": "CONNECTED",
        "evangelist": "CONNECTED",
        "other": rng.choice(("UNQUALIFIED", "BAD_TIMING")),
    }[stage]


def _build_owners_rows(extracted_at: datetime, batch_id: str) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    created_base = datetime(2024, 11, 15, 12, 0, 0)
    for idx, spec in enumerate(OWNERS_SPEC):
        email = f"{spec['first'].lower()}.{spec['last'].lower()}@quillfield.example"
        is_archived = bool(spec.get("archived", False))
        rows.append(
            {
                "owner_id": spec["id"],
                "email": email,
                "first_name": spec["first"],
                "last_name": spec["last"],
                "user_id": spec["user_id"],
                "team_id": spec["team_id"],
                "team_name": spec["team"],
                "archived": is_archived,
                "created_at": created_base + timedelta(days=idx),
                "updated_at": datetime(2025, 9, 1, 9, 0, 0) if is_archived else datetime(2026, 10, 1, 9, 0, 0),
                "_extracted_at": extracted_at,
                "_batch_id": batch_id,
            }
        )
    return rows


def _build_pipeline_stage_rows(extracted_at: datetime, batch_id: str) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    created_at = datetime(2024, 11, 1, 10, 0, 0)
    updated_at = datetime(2026, 1, 10, 10, 0, 0)
    for pipe in PIPELINES_SPEC:
        for stage_id, label, order, prob, is_closed, is_won in pipe["stages"]:
            rows.append(
                {
                    "pipeline_id": pipe["pipeline_id"],
                    "pipeline_label": pipe["pipeline_label"],
                    "pipeline_display_order": pipe["pipeline_display_order"],
                    "pipeline_archived": False,
                    "stage_id": stage_id,
                    "stage_label": label,
                    "stage_display_order": order,
                    "probability": prob,
                    "is_closed": is_closed,
                    "is_won": is_won,
                    "stage_archived": False,
                    "created_at": created_at,
                    "updated_at": updated_at,
                    "_extracted_at": extracted_at,
                    "_batch_id": batch_id,
                }
            )
    return rows


def _build_property_definition_rows(extracted_at: datetime, batch_id: str) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []

    def add_enum(obj: str, name: str, label: str, group: str, options: Sequence[tuple[str, str]]) -> None:
        for idx, (val, opt_label) in enumerate(options):
            rows.append(
                {
                    "object_type": obj,
                    "property_name": name,
                    "property_label": label,
                    "property_type": "enumeration",
                    "field_type": "select",
                    "group_name": group,
                    "option_value": val,
                    "option_label": opt_label,
                    "option_display_order": idx,
                    "option_hidden": False,
                    "archived": False,
                    "_extracted_at": extracted_at,
                    "_batch_id": batch_id,
                }
            )

    def add_scalar(obj: str, name: str, label: str, prop_type: str, field_type: str, group: str) -> None:
        rows.append(
            {
                "object_type": obj,
                "property_name": name,
                "property_label": label,
                "property_type": prop_type,
                "field_type": field_type,
                "group_name": group,
                "option_value": "",
                "option_label": None,
                "option_display_order": None,
                "option_hidden": False,
                "archived": False,
                "_extracted_at": extracted_at,
                "_batch_id": batch_id,
            }
        )

    add_enum(
        "contacts",
        "lifecyclestage",
        "Lifecycle Stage",
        "contactinformation",
        [(s, s.replace("_", " ").title()) for s in LIFECYCLE_STAGES],
    )
    add_enum(
        "contacts",
        "hs_lead_status",
        "Lead Status",
        "contactinformation",
        [(s, s.replace("_", " ").title()) for s in LEAD_STATUSES],
    )
    add_enum(
        "contacts",
        "hs_analytics_source",
        "Original Traffic Source",
        "analyticsinformation",
        [(src, lbl) for src, lbl, _ in ANALYTICS_SOURCES],
    )
    add_enum(
        "deals",
        "dealtype",
        "Deal Type",
        "dealinformation",
        [("newbusiness", "New Business"), ("existingbusiness", "Existing Business")],
    )
    add_enum(
        "calls",
        "hs_call_direction",
        "Call Direction",
        "callinformation",
        [("INBOUND", "Inbound"), ("OUTBOUND", "Outbound")],
    )
    add_enum(
        "calls",
        "hs_call_status",
        "Call Status",
        "callinformation",
        [
            ("COMPLETED", "Completed"),
            ("CANCELED", "Canceled"),
            ("NO_ANSWER", "No Answer"),
            ("BUSY", "Busy"),
            ("FAILED", "Failed"),
        ],
    )
    add_enum(
        "calls",
        "hs_call_disposition",
        "Call Outcome",
        "callinformation",
        [(guid, lbl) for guid, lbl, _ in CALL_DISPOSITIONS],
    )
    add_enum(
        "meetings",
        "hs_meeting_outcome",
        "Meeting Outcome",
        "meetinginformation",
        [(out, out.replace("_", " ").title()) for out, _ in MEETING_OUTCOMES],
    )
    add_scalar("deals", "amount", "Amount", "number", "number", "dealinformation")
    add_scalar("deals", "closedate", "Close Date", "datetime", "date", "dealinformation")
    add_scalar("companies", "annualrevenue", "Annual Revenue", "number", "number", "companyinformation")
    add_scalar("companies", "numberofemployees", "Number of Employees", "number", "number", "companyinformation")
    add_scalar("calls", "hs_call_duration", "Call Duration (ms)", "number", "number", "callinformation")
    return rows


def generate_synthetic_landing(
    output_dir: Path | str,
    *,
    seed: int = 20260901,
    scale: float = 1.0,
    clean: bool = True,
) -> SynthSummary:
    """Generate deterministic Quillfield Software Parquet batches under ``output_dir/hubspot/``."""
    if scale <= 0:
        raise ValueError(f"scale must be > 0, got {scale}")

    rng = random.Random(seed)
    base_dir = Path(output_dir)
    source_dir = base_dir / SOURCE_NAME
    if clean and source_dir.exists():
        shutil.rmtree(source_dir)

    landing = LocalLanding(base_dir=base_dir, source=SOURCE_NAME)

    n_companies = max(20, int(round(3000 * scale)))
    n_contacts = max(60, int(round(9000 * scale)))
    n_new_deals = max(25, int(round(2600 * scale)))
    n_exp_deals = max(8, int(round(650 * scale)))
    n_calls = max(60, int(round(9600 * scale)))
    n_meetings = max(30, int(round(4400 * scale)))

    # Containers per batch index (0 = initial, 1 = inc01, 2 = inc02)
    batches: list[dict[str, list[dict[str, Any]]]] = [
        {t: [] for t in ALL_TABLES} for _ in range(3)
    ]

    # Reference tables: full refresh in every batch (mirrors real full-refresh cadence)
    for b_idx, b_ts in ((0, BATCH_1_AT), (1, BATCH_2_AT), (2, BATCH_3_AT)):
        bid = BATCH_IDS[b_idx]
        batches[b_idx]["owners"] = _build_owners_rows(b_ts, bid)
        batches[b_idx]["pipeline_stages"] = _build_pipeline_stage_rows(b_ts, bid)
        batches[b_idx]["property_definitions"] = _build_property_definition_rows(b_ts, bid)

    # Canonical state registries so every batch emits exact live-extractor shapes
    companies_meta: list[dict[str, Any]] = []
    company_by_id: dict[str, dict[str, Any]] = {}
    contacts_by_company: dict[str, list[dict[str, Any]]] = {}
    all_contacts_meta: list[dict[str, Any]] = []
    contact_by_id: dict[str, dict[str, Any]] = {}
    deals_meta: list[dict[str, Any]] = []
    deal_by_id: dict[str, dict[str, Any]] = {}
    calls_meta: list[dict[str, Any]] = []
    call_by_id: dict[str, dict[str, Any]] = {}
    meetings_meta: list[dict[str, Any]] = []
    meeting_by_id: dict[str, dict[str, Any]] = {}

    won_company_pool: list[dict[str, Any]] = []
    country_choices = [((c, cities), w) for c, cities, w in LATAM_COUNTRIES]
    source_weights = [(src, w) for src, _, w in ANALYTICS_SOURCES]
    disp_weights = [(guid, w) for guid, _, w in CALL_DISPOSITIONS]
    outcome_weights = list(MEETING_OUTCOMES)

    company_seq = 0
    contact_seq = 0
    deal_seq = 0
    call_seq = 0
    meeting_seq = 0

    def _create_company(
        *,
        created_at: datetime,
        updated_at: datetime,
        extracted_at: datetime,
        batch_id: str,
    ) -> dict[str, Any]:
        nonlocal company_seq
        company_seq += 1
        i = company_seq
        comp_id = str(100000 + i)
        prefix = COMPANY_PREFIXES[(i * 7 + rng.randint(0, 11)) % len(COMPANY_PREFIXES)]
        suffix = COMPANY_SUFFIXES[(i * 3 + rng.randint(0, 7)) % len(COMPANY_SUFFIXES)]
        name = f"{prefix} {suffix} {i}"
        slug = f"{prefix.lower()}{suffix.lower()}{i}"
        country, cities = _weighted_choice(rng, country_choices)
        city = rng.choice(cities)
        # RFC 2606 reserved .example domain (guaranteed non-real)
        domain = f"{slug}.example"
        segment = "Mid-Market" if rng.random() < 0.30 else "SMB"
        employees = rng.randint(55, 420) if segment == "Mid-Market" else rng.randint(6, 54)
        rev = int(employees * rng.uniform(32000, 95000))
        owner_id = rng.choice(MM_OWNER_IDS if segment == "Mid-Market" else SMB_OWNER_IDS)

        # Deliberate data-quality traps: empty string on ~2.5% of numeric properties; whitespace on ~1%
        rev_str: str | None = "" if rng.random() < 0.025 else str(rev)
        if rng.random() < 0.025:
            emp_str: str | None = ""
        elif rng.random() < 0.01:
            emp_str = f" {employees} "
        else:
            emp_str = str(employees)

        row = {
            "company_id": comp_id,
            "name": name,
            "domain": domain,
            "industry": rng.choice(INDUSTRIES),
            "country": country,
            "city": city,
            "annualrevenue": rev_str,
            "numberofemployees": emp_str,
            "lifecyclestage": "lead",
            "hubspot_owner_id": owner_id,
            "createdate": _format_hubspot_date_prop(rng, created_at),
            "hs_lastmodifieddate": format_iso_z(updated_at),
            "created_at": created_at,
            "updated_at": updated_at,
            "archived": False,
            "archived_at": None,
            "_extracted_at": extracted_at,
            "_batch_id": batch_id,
        }
        meta = {
            "company_id": comp_id,
            "domain": domain,
            "segment": segment,
            "owner_id": owner_id,
            "created_at": created_at,
            "updated_at": updated_at,
            "archived": False,
            "row": row,
        }
        companies_meta.append(meta)
        company_by_id[comp_id] = meta
        contacts_by_company[comp_id] = []
        return meta

    def _create_contact(
        *,
        comp: dict[str, Any],
        created_at: datetime,
        extracted_at: datetime,
        batch_id: str,
        is_initial: bool,
    ) -> dict[str, Any]:
        nonlocal contact_seq
        contact_seq += 1
        i = contact_seq
        contact_id = str(200000 + i)
        first = rng.choice(FIRST_NAMES)
        last = rng.choice(LAST_NAMES)
        base_email = f"{first.lower()}.{last.lower()}.{i}@{comp['domain']}"

        # Trap: ~1.5% duplicate emails with altered casing & surrounding whitespace
        if i > 10 and rng.random() < 0.015:
            prior = all_contacts_meta[rng.randint(0, len(all_contacts_meta) - 1)]
            if rng.random() < 0.5:
                raw_email = f"  {prior['canonical_email'].upper()} "
            else:
                raw_email = prior["canonical_email"].title()
        else:
            raw_email = base_email

        source = _weighted_choice(rng, source_weights)

        if is_initial:
            roll = rng.random()
            if roll < 0.03:
                stages_path = ["other"]
            elif roll < 0.14:
                stages_path = ["subscriber"]
            elif roll < 0.42:
                stages_path = ["subscriber", "lead"] if rng.random() < 0.35 else ["lead"]
            elif roll < 0.66:
                stages_path = ["lead", "marketingqualifiedlead"]
            elif roll < 0.80:
                stages_path = ["lead", "marketingqualifiedlead", "salesqualifiedlead"]
            elif roll < 0.92:
                stages_path = ["lead", "marketingqualifiedlead", "salesqualifiedlead", "opportunity"]
            else:
                stages_path = ["lead", "marketingqualifiedlead", "salesqualifiedlead", "opportunity", "customer"]
                if rng.random() < 0.08:
                    stages_path.append("evangelist")
        else:
            stages_path = ["subscriber"] if rng.random() < 0.25 else ["lead"]

        raw_deltas: list[timedelta] = []
        for idx_s, stg in enumerate(stages_path):
            if idx_s > 0:
                delta_days = rng.randint(2, 18) if stg != "customer" else rng.randint(20, 65)
                raw_deltas.append(timedelta(days=delta_days, hours=rng.randint(1, 9)))

        ceiling = extracted_at - timedelta(hours=1)
        avail_sec = max(3600.0, (ceiling - created_at).total_seconds())
        total_sec = sum(d.total_seconds() for d in raw_deltas)
        scale_factor = min(1.0, avail_sec / total_sec) if total_sec > 0 else 1.0

        cur_dt = created_at
        hist_entries: list[dict[str, Any]] = []
        for idx_s, stg in enumerate(stages_path):
            if idx_s > 0:
                step_sec = max(600.0, raw_deltas[idx_s - 1].total_seconds() * scale_factor)
                cur_dt = cur_dt + timedelta(seconds=int(step_sec))
            hist_entries.append(
                {
                    "lifecyclestage": stg,
                    "entered_at": cur_dt,
                    "source_type": "AUTOMATION_PLATFORM" if stg in ("marketingqualifiedlead", "lead") else "CRM_UI",
                    "source_id": "wf_lifecycle_v2" if stg == "marketingqualifiedlead" else None,
                    "updated_by_user_id": 5001 + (i % 14),
                }
            )

        hist_entries = hist_entries[-CONTACT_HISTORY_CAP:]
        final_stage = hist_entries[-1]["lifecyclestage"]
        updated_at = hist_entries[-1]["entered_at"]

        c_row = {
            "contact_id": contact_id,
            "email": raw_email,
            "firstname": first,
            "lastname": last,
            "jobtitle": rng.choice(JOB_TITLES),
            "lifecyclestage": final_stage,
            "hs_lead_status": _lead_status_for_stage(rng, final_stage),
            "hs_analytics_source": source,
            "hubspot_owner_id": comp["owner_id"],
            "associatedcompanyid": comp["company_id"],
            "createdate": _format_hubspot_date_prop(rng, created_at),
            "lastmodifieddate": format_iso_z(updated_at),
            "created_at": created_at,
            "updated_at": updated_at,
            "archived": False,
            "archived_at": None,
            "_extracted_at": extracted_at,
            "_batch_id": batch_id,
        }

        meta = {
            "contact_id": contact_id,
            "canonical_email": base_email,
            "company_id": comp["company_id"],
            "source": source,
            "final_stage": final_stage,
            "created_at": created_at,
            "updated_at": updated_at,
            "archived": False,
            "row": c_row,
            "lifecycle_history": hist_entries,
        }
        contacts_by_company[comp["company_id"]].append(meta)
        all_contacts_meta.append(meta)
        contact_by_id[contact_id] = meta
        return meta

    def _simulate_deal(
        *,
        pipeline_id: str,
        dealtype: str,
        comp: dict[str, Any],
        created_at: datetime,
        owner_id: str,
        segment: str,
        extracted_at: datetime,
        batch_id: str,
    ) -> dict[str, Any]:
        nonlocal deal_seq
        deal_seq += 1
        deal_id = str(300000 + deal_seq)
        is_exp = pipeline_id == "renewals_expansion"
        open_stages = EXP_OPEN_STAGES if is_exp else NEW_BIZ_OPEN_STAGES
        won_stage = "renewal_closedwon" if is_exp else "closedwon"
        lost_stage = "renewal_closedlost" if is_exp else "closedlost"

        # Lognormal ARR amounts by segment
        if is_exp:
            raw_amt = math.exp(rng.gauss(math.log(16000), 0.50))
        elif segment == "Mid-Market":
            raw_amt = math.exp(rng.gauss(math.log(36000), 0.48))
        else:
            raw_amt = math.exp(rng.gauss(math.log(10500), 0.45))
        amount_val = round(max(1800.0, min(raw_amt, 240000.0)), 2)

        age_days = (extracted_at - created_at).days
        if age_days < 22:
            outcome = "open"
        elif age_days < 75 and rng.random() < 0.55:
            outcome = "open"
        elif age_days < 120 and rng.random() < 0.16:
            outcome = "open"
        else:
            win_prob = 0.68 if is_exp else (0.19 if segment == "Mid-Market" else 0.24)
            outcome = "won" if rng.random() < win_prob else "lost"

        # Build realistic stage trajectory (forward, occasional skip, occasional backward, rare reopen)
        stage_events: list[dict[str, Any]] = [
            {
                "stage": open_stages[0],
                "entered_at": created_at,
                "source_type": "CRM_UI",
                "source_id": None,
                "updated_by_user_id": 5001 + (int(owner_id) % 14),
            }
        ]

        if outcome == "won":
            target_idx = len(open_stages) - 1
        elif outcome == "lost":
            target_idx = rng.choices(
                range(len(open_stages)),
                weights=[30, 28, 22, 12, 8][: len(open_stages)],
            )[0]
        else:
            max_idx = min(len(open_stages) - 1, max(0, age_days // 15))
            target_idx = rng.randint(0, max_idx)

        step_scale = 1.25 if segment == "Mid-Market" else (0.85 if is_exp else 0.95)
        raw_steps: list[tuple[str, timedelta, str]] = []
        idx = 0
        did_backward = False
        while idx < target_idx:
            if idx + 2 <= target_idx and rng.random() < 0.12:
                idx += 2
            else:
                idx += 1
            step_days = max(2, int(round(rng.uniform(5, 19) * step_scale)))
            raw_steps.append((open_stages[idx], timedelta(days=step_days, hours=rng.randint(1, 8)), "CRM_UI"))

            if not did_backward and idx >= 2 and rng.random() < 0.10:
                did_backward = True
                back_stage = open_stages[idx - 1]
                raw_steps.append((back_stage, timedelta(days=rng.randint(2, 7), hours=rng.randint(1, 6)), "CRM_UI"))
                raw_steps.append(
                    (open_stages[idx], timedelta(days=rng.randint(3, 10), hours=rng.randint(1, 6)), "CRM_UI")
                )

        closed_lost_reason: str | None = None
        if outcome == "won":
            close_days = max(3, int(round(rng.uniform(6, 16) * step_scale)))
            raw_steps.append((won_stage, timedelta(days=close_days, hours=rng.randint(1, 6)), "CRM_UI"))
        elif outcome == "lost":
            close_days = max(2, int(round(rng.uniform(4, 15) * step_scale)))
            raw_steps.append((lost_stage, timedelta(days=close_days, hours=rng.randint(1, 6)), "CRM_UI"))
            closed_lost_reason = rng.choice(CLOSED_LOST_REASONS)

        ceiling = extracted_at - timedelta(hours=1)
        avail_sec = max(3600.0, (ceiling - created_at).total_seconds())
        total_sec = sum(d.total_seconds() for _, d, _ in raw_steps)
        fit_scale = min(1.0, avail_sec / total_sec) if total_sec > 0 else 1.0

        cur_dt = created_at
        for stg, delta, src_type in raw_steps:
            step_sec = max(900.0, delta.total_seconds() * fit_scale)
            cur_dt = cur_dt + timedelta(seconds=int(step_sec))
            stage_events.append(
                {
                    "stage": stg,
                    "entered_at": cur_dt,
                    "source_type": src_type,
                    "source_id": None,
                    "updated_by_user_id": 5001 + (int(owner_id) % 14),
                }
            )

        if outcome == "won":
            closedate_dt = cur_dt
        elif outcome == "lost":
            closedate_dt = cur_dt
            if (extracted_at - cur_dt).days > 25 and rng.random() < 0.03:
                reopen_dt = cur_dt + timedelta(days=rng.randint(10, 22))
                reopen_stage = open_stages[min(2, len(open_stages) - 1)]
                stage_events.append(
                    {
                        "stage": reopen_stage,
                        "entered_at": reopen_dt,
                        "source_type": "CRM_UI",
                        "source_id": None,
                        "updated_by_user_id": 5001 + (int(owner_id) % 14),
                    }
                )
                cur_dt = reopen_dt
                outcome = "open"
                closed_lost_reason = None
                closedate_dt = min(extracted_at + timedelta(days=45), reopen_dt + timedelta(days=35))
        else:
            closedate_dt = cur_dt + timedelta(days=rng.randint(15, 75))

        stage_events = stage_events[-DEAL_HISTORY_CAP:]
        final_stage = stage_events[-1]["stage"]
        updated_at = stage_events[-1]["entered_at"]

        # Data-quality traps (NEVER corrupt closed-won amount or closedate so financial reconciliations hold)
        if outcome != "won" and rng.random() < 0.025:
            amount_str: str | None = ""
        elif rng.random() < 0.015:
            amount_str = f" {amount_val:.2f} "
        else:
            amount_str = f"{amount_val:.2f}"

        if outcome != "won" and rng.random() < 0.02:
            closedate_str: str | None = ""
        else:
            closedate_str = _format_hubspot_date_prop(rng, closedate_dt)

        deal_label = "Expansion" if is_exp else "FieldOps"
        dealname = f"{comp['row']['name']} - {deal_label} ({segment})"

        deal_row = {
            "deal_id": deal_id,
            "dealname": dealname,
            "pipeline": pipeline_id,
            "dealstage": final_stage,
            "dealtype": dealtype,
            "amount": amount_str,
            "deal_currency_code": "USD",
            "closedate": closedate_str,
            "createdate": _format_hubspot_date_prop(rng, created_at),
            "hs_lastmodifieddate": format_iso_z(updated_at),
            "hubspot_owner_id": owner_id,
            "hs_closed_lost_reason": closed_lost_reason,
            "created_at": created_at,
            "updated_at": updated_at,
            "archived": False,
            "archived_at": None,
            "_extracted_at": extracted_at,
            "_batch_id": batch_id,
        }

        # Associations: ~3% of new-business deals deliberately lack a company association
        company_assocs: list[dict[str, Any]] = []
        has_company = is_exp or rng.random() >= 0.03
        if has_company:
            company_assocs.append(
                {
                    "company_id": comp["company_id"],
                    "type_id": ASSOC_DEAL_TO_COMPANY_PRIMARY,
                    "label": "Primary",
                    "category": "HUBSPOT_DEFINED",
                    "is_primary": True,
                }
            )
            if rng.random() < 0.05:
                other_comp = rng.choice(companies_meta)
                if other_comp["company_id"] != comp["company_id"]:
                    company_assocs.append(
                        {
                            "company_id": other_comp["company_id"],
                            "type_id": ASSOC_DEAL_TO_COMPANY_UNLABELED,
                            "label": None,
                            "category": "HUBSPOT_DEFINED",
                            "is_primary": False,
                        }
                    )

        contact_assocs: list[dict[str, Any]] = []
        comp_contacts = contacts_by_company.get(comp["company_id"]) or []
        if comp_contacts:
            chosen = comp_contacts[: min(len(comp_contacts), rng.choices([1, 2, 3], weights=[55, 35, 10])[0])]
            for c_meta in chosen:
                contact_assocs.append(
                    {
                        "contact_id": c_meta["contact_id"],
                        "type_id": ASSOC_DEAL_TO_CONTACT,
                        "label": None,
                        "category": "HUBSPOT_DEFINED",
                    }
                )

        meta = {
            "deal_id": deal_id,
            "pipeline_id": pipeline_id,
            "segment": segment,
            "owner_id": owner_id,
            "outcome": outcome,
            "final_stage": final_stage,
            "closedate_dt": closedate_dt,
            "updated_at": updated_at,
            "archived": False,
            "comp": comp,
            "row": deal_row,
            "stage_history": stage_events,
            "company_assocs": company_assocs,
            "contact_assocs": contact_assocs,
        }
        deals_meta.append(meta)
        deal_by_id[deal_id] = meta
        if outcome == "won" and not is_exp:
            won_company_pool.append(comp)
        return meta

    def _create_call(
        *,
        ts: datetime,
        extracted_at: datetime,
        batch_id: str,
        is_initial: bool,
    ) -> dict[str, Any]:
        nonlocal call_seq
        call_seq += 1
        call_id = str(400000 + call_seq)
        owner_id = rng.choice(ACTIVE_OWNER_IDS)
        direction = "OUTBOUND" if (not is_initial or rng.random() < 0.78) else "INBOUND"
        disp = _weighted_choice(rng, disp_weights)
        connected = disp == CALL_DISPOSITIONS[0][0]
        status = (
            "COMPLETED"
            if (connected or not is_initial)
            else rng.choice(("COMPLETED", "NO_ANSWER", "BUSY", "CANCELED"))
        )
        dur_ms = rng.randint(120_000, 1_950_000) if connected else rng.randint(5_000, 75_000)
        dur_str = "" if (is_initial and rng.random() < 0.02) else str(dur_ms)
        title = (
            f"{'Discovery' if direction == 'OUTBOUND' else 'Inbound'} Call #{call_seq}"
            if is_initial
            else f"Follow-up Call #{call_id}"
        )
        row = {
            "call_id": call_id,
            "hs_timestamp": _format_hubspot_date_prop(rng, ts, allow_ms_trap=is_initial),
            "hs_call_title": title,
            "hs_call_direction": direction,
            "hs_call_disposition": disp,
            "hs_call_duration": dur_str,
            "hs_call_status": status,
            "hubspot_owner_id": owner_id,
            "hs_lastmodifieddate": format_iso_z(ts),
            "created_at": ts,
            "updated_at": ts,
            "archived": False,
            "archived_at": None,
            "_extracted_at": extracted_at,
            "_batch_id": batch_id,
        }
        meta = {"call_id": call_id, "updated_at": ts, "archived": False, "row": row}
        calls_meta.append(meta)
        call_by_id[call_id] = meta
        return meta

    def _create_meeting(
        *,
        start_dt: datetime,
        extracted_at: datetime,
        batch_id: str,
        is_initial: bool,
    ) -> dict[str, Any]:
        nonlocal meeting_seq
        meeting_seq += 1
        meeting_id = str(500000 + meeting_seq)
        owner_id = rng.choice(ACTIVE_OWNER_IDS)
        end_dt = start_dt + timedelta(minutes=rng.choice((30, 45, 60)) if is_initial else 45)
        outcome = _weighted_choice(rng, outcome_weights)
        title = (
            rng.choice(("Product Demo", "Discovery Sync", "Technical Scoping", "Contract Review", "QBR & Renewal"))
            if is_initial
            else "Pipeline Check-in"
        )
        row = {
            "meeting_id": meeting_id,
            "hs_timestamp": _format_hubspot_date_prop(rng, start_dt, allow_ms_trap=is_initial),
            "hs_meeting_title": title,
            "hs_meeting_outcome": outcome,
            "hs_meeting_start_time": format_iso_z(start_dt),
            "hs_meeting_end_time": format_iso_z(end_dt),
            "hubspot_owner_id": owner_id,
            "hs_lastmodifieddate": format_iso_z(end_dt),
            "created_at": start_dt - timedelta(days=rng.randint(1, 5) if is_initial else 1),
            "updated_at": end_dt,
            "archived": False,
            "archived_at": None,
            "_extracted_at": extracted_at,
            "_batch_id": batch_id,
        }
        meta = {"meeting_id": meeting_id, "updated_at": end_dt, "archived": False, "row": row}
        meetings_meta.append(meta)
        meeting_by_id[meeting_id] = meta
        return meta

    def _stamp_near_watermark(
        metas: Sequence[dict[str, Any]],
        *,
        anchor_ts: datetime,
        cursor_prop: str,
        batch_map: dict[str, dict[str, Any]] | None = None,
        id_key: str | None = None,
    ) -> None:
        """Place selected active records inside [anchor_ts - 9m, anchor_ts - 30s].

        All other records in the batch sit <= anchor_ts - 25m, so the batch watermark falls
        in [anchor_ts - 9m, anchor_ts - 30s] and exactly these records are re-extracted by
        the next batch's 10-minute overlap window.
        """
        for meta in metas:
            near_ts = anchor_ts - timedelta(seconds=rng.randint(30, 540))
            meta["updated_at"] = near_ts
            meta["row"]["updated_at"] = near_ts
            meta["row"][cursor_prop] = format_iso_z(near_ts)
            if batch_map is not None and id_key is not None:
                rid = meta[id_key]
                if rid in batch_map:
                    batch_map[rid]["updated_at"] = near_ts
                    batch_map[rid][cursor_prop] = format_iso_z(near_ts)

    def _emit_child_tables_for_batch(b_idx: int, b_ts: datetime, bid: str) -> None:
        """Emit full property histories and current associations for every active deal/contact in a batch."""
        for deal_row in batches[b_idx]["deals"]:
            if deal_row["archived"]:
                continue
            d_meta = deal_by_id[deal_row["deal_id"]]
            for ev in d_meta["stage_history"][-DEAL_HISTORY_CAP:]:
                batches[b_idx]["deal_stage_history"].append(
                    {
                        "deal_id": d_meta["deal_id"],
                        "stage": ev["stage"],
                        "entered_at": ev["entered_at"],
                        "source_type": ev["source_type"],
                        "source_id": ev["source_id"],
                        "updated_by_user_id": ev["updated_by_user_id"],
                        "_extracted_at": b_ts,
                        "_batch_id": bid,
                    }
                )
            for assoc in d_meta["company_assocs"]:
                batches[b_idx]["deal_company_associations"].append(
                    {
                        "deal_id": d_meta["deal_id"],
                        "company_id": assoc["company_id"],
                        "type_id": assoc["type_id"],
                        "label": assoc["label"],
                        "category": assoc["category"],
                        "is_primary": assoc["is_primary"],
                        "_extracted_at": b_ts,
                        "_batch_id": bid,
                    }
                )
            for assoc in d_meta["contact_assocs"]:
                batches[b_idx]["deal_contact_associations"].append(
                    {
                        "deal_id": d_meta["deal_id"],
                        "contact_id": assoc["contact_id"],
                        "type_id": assoc["type_id"],
                        "label": assoc["label"],
                        "category": assoc["category"],
                        "_extracted_at": b_ts,
                        "_batch_id": bid,
                    }
                )

        for contact_row in batches[b_idx]["contacts"]:
            if contact_row["archived"]:
                continue
            c_meta = contact_by_id[contact_row["contact_id"]]
            for ev in c_meta["lifecycle_history"][-CONTACT_HISTORY_CAP:]:
                batches[b_idx]["contact_lifecycle_history"].append(
                    {
                        "contact_id": c_meta["contact_id"],
                        "lifecyclestage": ev["lifecyclestage"],
                        "entered_at": ev["entered_at"],
                        "source_type": ev["source_type"],
                        "source_id": ev["source_id"],
                        "updated_by_user_id": ev["updated_by_user_id"],
                        "_extracted_at": b_ts,
                        "_batch_id": bid,
                    }
                )

    # ------------------------------------------------------------------
    # 1. Batch 1 (Initial Full Load)
    # ------------------------------------------------------------------
    b1_regular_ceiling = BATCH_1_AT - timedelta(minutes=25)

    for _ in range(n_companies):
        created_at = _sample_created_timestamp(rng, WINDOW_START, BATCH_1_AT - timedelta(days=1))
        updated_at = min(b1_regular_ceiling, created_at + timedelta(days=rng.randint(0, 20)))
        meta = _create_company(
            created_at=created_at,
            updated_at=updated_at,
            extracted_at=BATCH_1_AT,
            batch_id=BATCH_IDS[0],
        )
        batches[0]["companies"].append(meta["row"])

    for i in range(1, n_contacts + 1):
        comp = companies_meta[(i - 1) % n_companies] if i <= n_companies else rng.choice(companies_meta)
        created_at = max(
            comp["created_at"],
            _sample_created_timestamp(rng, comp["created_at"], BATCH_1_AT - timedelta(hours=12)),
        )
        meta = _create_contact(
            comp=comp,
            created_at=created_at,
            extracted_at=BATCH_1_AT,
            batch_id=BATCH_IDS[0],
            is_initial=True,
        )
        batches[0]["contacts"].append(meta["row"])

    for _ in range(n_new_deals):
        comp = rng.choice(companies_meta)
        created_at = _sample_created_timestamp(
            rng,
            max(WINDOW_START, comp["created_at"]),
            BATCH_1_AT - timedelta(days=1),
        )
        if created_at < datetime(2025, 7, 1) and comp["segment"] == "SMB" and rng.random() < 0.08:
            owner_id = "115"
        else:
            owner_id = comp["owner_id"]
        meta = _simulate_deal(
            pipeline_id="default",
            dealtype="newbusiness",
            comp=comp,
            created_at=created_at,
            owner_id=owner_id,
            segment=comp["segment"],
            extracted_at=BATCH_1_AT,
            batch_id=BATCH_IDS[0],
        )
        batches[0]["deals"].append(meta["row"])

    exp_pool = won_company_pool or companies_meta
    for _ in range(n_exp_deals):
        comp = rng.choice(exp_pool)
        min_start = min(BATCH_1_AT - timedelta(days=10), comp["created_at"] + timedelta(days=90))
        created_at = _sample_created_timestamp(rng, max(WINDOW_START, min_start), BATCH_1_AT - timedelta(days=1))
        meta = _simulate_deal(
            pipeline_id="renewals_expansion",
            dealtype="existingbusiness",
            comp=comp,
            created_at=created_at,
            owner_id=rng.choice(EXP_OWNER_IDS),
            segment="Expansion",
            extracted_at=BATCH_1_AT,
            batch_id=BATCH_IDS[0],
        )
        batches[0]["deals"].append(meta["row"])

    for _ in range(n_calls):
        ts = _sample_created_timestamp(rng, WINDOW_START, BATCH_1_AT - timedelta(hours=1))
        meta = _create_call(ts=ts, extracted_at=BATCH_1_AT, batch_id=BATCH_IDS[0], is_initial=True)
        batches[0]["calls"].append(meta["row"])

    for _ in range(n_meetings):
        start_dt = _sample_created_timestamp(rng, WINDOW_START, BATCH_1_AT - timedelta(hours=2))
        meta = _create_meeting(start_dt=start_dt, extracted_at=BATCH_1_AT, batch_id=BATCH_IDS[0], is_initial=True)
        batches[0]["meetings"].append(meta["row"])

    # Stamp a realistic near-watermark cohort in Batch 1 so Batch 2 re-extracts them via 10-min overlap
    _stamp_near_watermark(
        rng.sample(companies_meta, k=min(8, len(companies_meta))),
        anchor_ts=BATCH_1_AT,
        cursor_prop="hs_lastmodifieddate",
    )
    _stamp_near_watermark(
        rng.sample(all_contacts_meta, k=min(12, len(all_contacts_meta))),
        anchor_ts=BATCH_1_AT,
        cursor_prop="lastmodifieddate",
    )
    _stamp_near_watermark(
        rng.sample(deals_meta, k=min(10, len(deals_meta))),
        anchor_ts=BATCH_1_AT,
        cursor_prop="hs_lastmodifieddate",
    )
    _stamp_near_watermark(
        rng.sample(calls_meta, k=min(6, len(calls_meta))),
        anchor_ts=BATCH_1_AT,
        cursor_prop="hs_lastmodifieddate",
    )
    _stamp_near_watermark(
        rng.sample(meetings_meta, k=min(4, len(meetings_meta))),
        anchor_ts=BATCH_1_AT,
        cursor_prop="hs_lastmodifieddate",
    )

    _emit_child_tables_for_batch(0, BATCH_1_AT, BATCH_IDS[0])

    prev_watermarks: dict[str, datetime] = {
        obj: max(r["updated_at"] for r in batches[0][obj] if not r["archived"])
        for obj in ("companies", "contacts", "deals", "calls", "meetings")
    }

    # Track soft-deleted records across batches (HubSpot archived=true sweep returns the whole recycle bin)
    archived_deals: list[dict[str, Any]] = []
    archived_contacts: list[dict[str, Any]] = []

    # ------------------------------------------------------------------
    # 2. Incremental Batches 2 & 3 (overlap window, updates, new rows, archived sweep)
    # ------------------------------------------------------------------
    for b_idx, b_ts in ((1, BATCH_2_AT), (2, BATCH_3_AT)):
        bid = BATCH_IDS[b_idx]
        win_start = BATCH_1_AT if b_idx == 1 else BATCH_2_AT

        companies_by_id: dict[str, dict[str, Any]] = {}
        contacts_by_id: dict[str, dict[str, Any]] = {}
        deals_by_id: dict[str, dict[str, Any]] = {}
        calls_by_id: dict[str, dict[str, Any]] = {}
        meetings_by_id: dict[str, dict[str, Any]] = {}

        overlap_ids: dict[str, set[str]] = {
            "companies": set(),
            "contacts": set(),
            "deals": set(),
            "calls": set(),
            "meetings": set(),
        }

        # a) Realistic 10-minute overlap re-extraction from previous batch's watermark
        for obj, pool, id_key, target_map in (
            ("companies", companies_meta, "company_id", companies_by_id),
            ("contacts", all_contacts_meta, "contact_id", contacts_by_id),
            ("deals", deals_meta, "deal_id", deals_by_id),
            ("calls", calls_meta, "call_id", calls_by_id),
            ("meetings", meetings_meta, "meeting_id", meetings_by_id),
        ):
            cutoff = prev_watermarks[obj] - timedelta(minutes=OVERLAP_MINUTES)
            for meta in pool:
                if not meta["archived"] and meta["updated_at"] >= cutoff:
                    dup = dict(meta["row"])
                    dup["_extracted_at"] = b_ts
                    dup["_batch_id"] = bid
                    rid = meta[id_key]
                    target_map[rid] = dup
                    overlap_ids[obj].add(rid)

        # b) Update existing companies
        eligible_companies = [
            co for co in companies_meta if not co["archived"] and co["company_id"] not in overlap_ids["companies"]
        ]
        n_upd_companies = min(max(3, int(round(10 * scale))), len(eligible_companies))
        for co in rng.sample(eligible_companies, k=n_upd_companies):
            upd_ts = win_start + timedelta(hours=rng.randint(2, 50))
            updated_row = dict(co["row"])
            updated_row["lifecyclestage"] = rng.choice(("lead", "opportunity", "customer"))
            updated_row["hs_lastmodifieddate"] = format_iso_z(upd_ts)
            updated_row["updated_at"] = upd_ts
            updated_row["_extracted_at"] = b_ts
            updated_row["_batch_id"] = bid
            co["row"] = updated_row
            co["updated_at"] = upd_ts
            companies_by_id[co["company_id"]] = updated_row

        # c) Advance existing contacts along lifecycle stages
        eligible_contacts = [
            c
            for c in all_contacts_meta
            if not c["archived"]
            and c["contact_id"] not in overlap_ids["contacts"]
            and c["final_stage"] in LIFECYCLE_PROGRESSION[:-1]
        ]
        n_upd_contacts = min(max(4, int(round(18 * scale))), len(eligible_contacts))
        for c in rng.sample(eligible_contacts, k=n_upd_contacts):
            cur_stg = c["final_stage"]
            next_stg = LIFECYCLE_PROGRESSION[LIFECYCLE_PROGRESSION.index(cur_stg) + 1]
            last_ent = c["lifecycle_history"][-1]["entered_at"]
            upd_ts = max(win_start + timedelta(hours=rng.randint(2, 50)), last_ent + timedelta(minutes=5))
            c["lifecycle_history"].append(
                {
                    "lifecyclestage": next_stg,
                    "entered_at": upd_ts,
                    "source_type": "AUTOMATION_PLATFORM" if next_stg == "marketingqualifiedlead" else "CRM_UI",
                    "source_id": "wf_lifecycle_v2" if next_stg == "marketingqualifiedlead" else None,
                    "updated_by_user_id": 5001 + (int(c["contact_id"]) % 14),
                }
            )
            c["lifecycle_history"] = c["lifecycle_history"][-CONTACT_HISTORY_CAP:]
            updated_row = dict(c["row"])
            updated_row["lifecyclestage"] = next_stg
            updated_row["hs_lead_status"] = _lead_status_for_stage(rng, next_stg)
            updated_row["lastmodifieddate"] = format_iso_z(upd_ts)
            updated_row["updated_at"] = upd_ts
            updated_row["_extracted_at"] = b_ts
            updated_row["_batch_id"] = bid
            c["final_stage"] = next_stg
            c["row"] = updated_row
            c["updated_at"] = upd_ts
            contacts_by_id[c["contact_id"]] = updated_row

        # d) Update open deals: stage advances, backward moves, closedate slips, owner reassignments, closures
        eligible_open_deals = [
            d
            for d in deals_meta
            if not d["archived"] and d["outcome"] == "open" and d["deal_id"] not in overlap_ids["deals"]
        ]
        sample_k = min(max(6, int(len(eligible_open_deals) * 0.14)), len(eligible_open_deals))
        for d in rng.sample(eligible_open_deals, k=sample_k):
            last_ent = d["stage_history"][-1]["entered_at"]
            upd_ts = max(win_start + timedelta(hours=rng.randint(2, 50)), last_ent + timedelta(minutes=5))
            updated_row = dict(d["row"])
            is_exp = d["pipeline_id"] == "renewals_expansion"
            open_stages = EXP_OPEN_STAGES if is_exp else NEW_BIZ_OPEN_STAGES
            cur_stg = d["final_stage"]

            action = rng.choices(
                ["advance", "slip_closedate", "reassign_owner", "move_backward", "close_won", "close_lost"],
                weights=[32, 24, 14, 10, 10, 10],
            )[0]

            new_stg = cur_stg
            if action == "advance" and cur_stg in open_stages:
                pos = open_stages.index(cur_stg)
                if pos + 1 < len(open_stages):
                    new_stg = open_stages[pos + 1]
            elif action == "move_backward" and cur_stg in open_stages:
                pos = open_stages.index(cur_stg)
                if pos > 0:
                    new_stg = open_stages[pos - 1]
            elif action == "slip_closedate":
                slipped = d["closedate_dt"] + timedelta(days=rng.randint(14, 45))
                d["closedate_dt"] = slipped
                updated_row["closedate"] = format_iso_z(slipped)
            elif action == "reassign_owner":
                team_pool = (
                    EXP_OWNER_IDS
                    if d["segment"] == "Expansion"
                    else (MM_OWNER_IDS if d["segment"] == "Mid-Market" else SMB_OWNER_IDS)
                )
                candidates = [oid for oid in team_pool if oid != d["owner_id"]]
                if candidates:
                    new_owner = rng.choice(candidates)
                    d["owner_id"] = new_owner
                    updated_row["hubspot_owner_id"] = new_owner
            elif action == "close_won":
                new_stg = "renewal_closedwon" if is_exp else "closedwon"
                d["outcome"] = "won"
                d["closedate_dt"] = upd_ts
                updated_row["closedate"] = format_iso_z(upd_ts)
                if not updated_row["amount"] or str(updated_row["amount"]).strip() == "":
                    updated_row["amount"] = "14500.00"
            elif action == "close_lost":
                new_stg = "renewal_closedlost" if is_exp else "closedlost"
                d["outcome"] = "lost"
                d["closedate_dt"] = upd_ts
                updated_row["closedate"] = format_iso_z(upd_ts)
                updated_row["hs_closed_lost_reason"] = rng.choice(CLOSED_LOST_REASONS)

            if new_stg != cur_stg:
                d["final_stage"] = new_stg
                updated_row["dealstage"] = new_stg
                d["stage_history"].append(
                    {
                        "stage": new_stg,
                        "entered_at": upd_ts,
                        "source_type": "CRM_UI",
                        "source_id": None,
                        "updated_by_user_id": 5001 + (int(d["owner_id"]) % 14),
                    }
                )
                d["stage_history"] = d["stage_history"][-DEAL_HISTORY_CAP:]

            updated_row["hs_lastmodifieddate"] = format_iso_z(upd_ts)
            updated_row["updated_at"] = upd_ts
            updated_row["_extracted_at"] = b_ts
            updated_row["_batch_id"] = bid
            d["row"] = updated_row
            d["updated_at"] = upd_ts
            deals_by_id[d["deal_id"]] = updated_row

        # e) Re-open 2 closed-lost deals in Batch 3 to exercise re-opening logic
        if b_idx == 2:
            eligible_reopen = [
                d
                for d in deals_meta
                if not d["archived"] and d["outcome"] == "lost" and d["deal_id"] not in deals_by_id
            ]
            for d in rng.sample(eligible_reopen, k=min(2, len(eligible_reopen))):
                last_ent = d["stage_history"][-1]["entered_at"]
                upd_ts = max(win_start + timedelta(hours=rng.randint(4, 36)), last_ent + timedelta(minutes=5))
                reopen_stg = "expansion_discovery" if d["pipeline_id"] == "renewals_expansion" else "qualifiedtobuy"
                updated_row = dict(d["row"])
                updated_row["dealstage"] = reopen_stg
                updated_row["hs_closed_lost_reason"] = None
                updated_row["closedate"] = format_iso_z(upd_ts + timedelta(days=40))
                updated_row["hs_lastmodifieddate"] = format_iso_z(upd_ts)
                updated_row["updated_at"] = upd_ts
                updated_row["_extracted_at"] = b_ts
                updated_row["_batch_id"] = bid
                d["final_stage"] = reopen_stg
                d["outcome"] = "open"
                d["closedate_dt"] = upd_ts + timedelta(days=40)
                d["stage_history"].append(
                    {
                        "stage": reopen_stg,
                        "entered_at": upd_ts,
                        "source_type": "CRM_UI",
                        "source_id": None,
                        "updated_by_user_id": 5001 + (int(d["owner_id"]) % 14),
                    }
                )
                d["stage_history"] = d["stage_history"][-DEAL_HISTORY_CAP:]
                d["row"] = updated_row
                d["updated_at"] = upd_ts
                deals_by_id[d["deal_id"]] = updated_row

        # f) Brand-new companies, contacts, deals, calls, and meetings in the incremental window
        for _ in range(max(1, int(round(6 * scale)))):
            ts = win_start + timedelta(hours=rng.randint(1, 50))
            meta = _create_company(created_at=ts, updated_at=ts, extracted_at=b_ts, batch_id=bid)
            companies_by_id[meta["company_id"]] = meta["row"]

        for _ in range(max(2, int(round(18 * scale)))):
            comp = rng.choice(companies_meta)
            ts = win_start + timedelta(hours=rng.randint(1, 50))
            meta = _create_contact(comp=comp, created_at=ts, extracted_at=b_ts, batch_id=bid, is_initial=False)
            contacts_by_id[meta["contact_id"]] = meta["row"]

        for _ in range(max(2, int(round(14 * scale)))):
            comp = rng.choice(companies_meta)
            created_at = win_start + timedelta(hours=rng.randint(1, 50))
            meta = _simulate_deal(
                pipeline_id="default",
                dealtype="newbusiness",
                comp=comp,
                created_at=created_at,
                owner_id=comp["owner_id"],
                segment=comp["segment"],
                extracted_at=b_ts,
                batch_id=bid,
            )
            deals_by_id[meta["deal_id"]] = meta["row"]

        for _ in range(max(4, int(round(50 * scale)))):
            ts = win_start + timedelta(hours=rng.randint(1, 50))
            meta = _create_call(ts=ts, extracted_at=b_ts, batch_id=bid, is_initial=False)
            calls_by_id[meta["call_id"]] = meta["row"]

        for _ in range(max(2, int(round(22 * scale)))):
            start_dt = win_start + timedelta(hours=rng.randint(2, 50))
            meta = _create_meeting(start_dt=start_dt, extracted_at=b_ts, batch_id=bid, is_initial=False)
            meetings_by_id[meta["meeting_id"]] = meta["row"]

        # g) In Batch 2, place a small cohort of fresh/updated records inside [BATCH_2_AT - 9m, BATCH_2_AT - 30s]
        # so Batch 3 also receives genuine 10-minute lookback overlap re-extraction rows.
        if b_idx == 1:
            for obj, lookup, batch_map, id_key, cursor_prop, target_k in (
                ("companies", company_by_id, companies_by_id, "company_id", "hs_lastmodifieddate", 3),
                ("contacts", contact_by_id, contacts_by_id, "contact_id", "lastmodifieddate", 5),
                ("deals", deal_by_id, deals_by_id, "deal_id", "hs_lastmodifieddate", 5),
                ("calls", call_by_id, calls_by_id, "call_id", "hs_lastmodifieddate", 4),
                ("meetings", meeting_by_id, meetings_by_id, "meeting_id", "hs_lastmodifieddate", 3),
            ):
                candidates = [
                    lookup[rid]
                    for rid in batch_map
                    if rid not in overlap_ids[obj] and not lookup[rid]["archived"]
                ]
                chosen = rng.sample(candidates, k=min(target_k, len(candidates)))
                _stamp_near_watermark(
                    chosen,
                    anchor_ts=BATCH_2_AT,
                    cursor_prop=cursor_prop,
                    batch_map=batch_map,
                    id_key=id_key,
                )

        # h) Archived / soft-deleted sweep records (recycle bin returns all archived records every run)
        eligible_archive_deals = [
            d for d in deals_meta if not d["archived"] and d["outcome"] == "lost" and d["deal_id"] not in deals_by_id
        ]
        for d in rng.sample(eligible_archive_deals, k=min(2, len(eligible_archive_deals))):
            arch_ts = win_start + timedelta(hours=rng.randint(10, 48))
            arch_row = dict(d["row"])
            arch_row["archived"] = True
            arch_row["archived_at"] = arch_ts
            arch_row["updated_at"] = arch_ts
            arch_row["hs_lastmodifieddate"] = format_iso_z(arch_ts)
            d["archived"] = True
            d["row"] = arch_row
            d["updated_at"] = arch_ts
            archived_deals.append(d)

        for d in archived_deals:
            sweep_row = dict(d["row"])
            sweep_row["_extracted_at"] = b_ts
            sweep_row["_batch_id"] = bid
            deals_by_id[d["deal_id"]] = sweep_row

        eligible_archive_contacts = [
            c for c in all_contacts_meta if not c["archived"] and c["contact_id"] not in contacts_by_id
        ]
        for c in rng.sample(eligible_archive_contacts, k=min(3, len(eligible_archive_contacts))):
            arch_ts = win_start + timedelta(hours=rng.randint(10, 48))
            arch_row = dict(c["row"])
            arch_row["archived"] = True
            arch_row["archived_at"] = arch_ts
            arch_row["updated_at"] = arch_ts
            arch_row["lastmodifieddate"] = format_iso_z(arch_ts)
            c["archived"] = True
            c["row"] = arch_row
            c["updated_at"] = arch_ts
            archived_contacts.append(c)

        for c in archived_contacts:
            sweep_row = dict(c["row"])
            sweep_row["_extracted_at"] = b_ts
            sweep_row["_batch_id"] = bid
            contacts_by_id[c["contact_id"]] = sweep_row

        # Finalize incremental object tables (guaranteed unique PKs within this batch)
        batches[b_idx]["companies"] = list(companies_by_id.values())
        batches[b_idx]["contacts"] = list(contacts_by_id.values())
        batches[b_idx]["deals"] = list(deals_by_id.values())
        batches[b_idx]["calls"] = list(calls_by_id.values())
        batches[b_idx]["meetings"] = list(meetings_by_id.values())

        for obj in ("companies", "contacts", "deals", "calls", "meetings"):
            active_ts = [r["updated_at"] for r in batches[b_idx][obj] if not r["archived"]]
            if active_ts:
                prev_watermarks[obj] = max(active_ts)

        # Emit full histories & current associations for every active deal/contact landed in this batch
        _emit_child_tables_for_batch(b_idx, b_ts, bid)

    # ------------------------------------------------------------------
    # 3. Write all 3 batches to Parquet strictly enforcing TABLE_SCHEMAS
    # ------------------------------------------------------------------
    total_counts: dict[str, int] = {t: 0 for t in ALL_TABLES}
    files_written = 0

    for b_idx, bid in enumerate(BATCH_IDS):
        for table_name in ALL_TABLES:
            rows = batches[b_idx][table_name]
            if b_idx > 0 and not rows:
                continue
            pa_table = records_to_table(table_name, rows)
            landing.write_table(table_name, pa_table, bid)
            total_counts[table_name] += pa_table.num_rows
            files_written += 1

    return SynthSummary(
        seed=seed,
        scale=scale,
        batches=BATCH_IDS,
        row_counts=total_counts,
        files_written=files_written,
    )
