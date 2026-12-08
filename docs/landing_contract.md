# HubSpot CRM Landing Contract (Bronze Layer)

This document defines the exact PyArrow / Parquet schema contract emitted by `ingestion/` for the fictional B2B SaaS company **Quillfield Software** (`source = hubspot`, `dbt` project `revenue_analytics`).

Every file is written as an immutable Snappy-compressed Parquet batch:

- **Local backend (`LANDING_BACKEND=local`)**: `data/landing/hubspot/<table>/<batch_id>.parquet`
- **Databricks Free Edition backend (`LANDING_BACKEND=volume`)**: `/Volumes/<catalog>/<schema>_raw/landing/hubspot/<table>/<batch_id>.parquet` (default catalog `workspace`, schema `revenue_analytics`, raw schema `revenue_analytics_raw`)

## Global Contract Rules

1. **API Version & Auth**: All live API calls target HubSpot's date-versioned `2026-09` REST endpoints (`/crm/.../2026-09/...`) authenticated with a HubSpot **Service Key** (`Authorization: Bearer $HUBSPOT_ACCESS_TOKEN`). Legacy `/crm/v3` and `/crm/v4` paths are never used.
2. **Timestamps**: All parsed timestamp columns (`created_at`, `updated_at`, `archived_at`, `entered_at`, `_extracted_at`) land as **naive UTC `timestamp[us]`** (never nanoseconds, never timezone-aware).
3. **Money & Ratio Precision**: Typed decimal reference columns (such as `pipeline_stages.probability`) use `decimal128(18, 2)`.
4. **Raw HubSpot Property Values**: In HubSpot's JSON API, CRM object properties (`amount`, `annualrevenue`, `numberofemployees`, `closedate`, `hs_call_duration`, etc.) arrive as strings (including empty strings `""` or millisecond epochs). Bronze preserves CRM object properties verbatim as `string` so extraction never fails on dirty user input; `dbt` staging (`stg_hubspot__*`) trims, converts `""` to `NULL`, and casts every column explicitly.
5. **Audit Columns**: Every row in every landed table carries `_extracted_at` (`timestamp[us]`, non-null) and `_batch_id` (`string`, non-null).
6. **In-Batch Uniqueness & Cross-Batch Deduplication**:
   - **Within a single Parquet batch file**, primary keys are strictly unique (zero duplicate PKs). The extractor deduplicates records across Search window boundaries and the archived sweep before writing, keeping the latest `updated_at`, then `archived = true`.
   - **Across batches**, incremental runs use a configurable 10-minute lookback overlap window (`updated_at >= previous_watermark - 10 minutes`) plus an archived-records list sweep (`archived=true`, which returns the full recycle bin each run).
   - **History & association re-landing**: `deal_stage_history`, `contact_lifecycle_history`, `deal_company_associations`, and `deal_contact_associations` are requested strictly for **active (non-archived)** IDs returned by incremental Search in that batch (never archived sweep IDs). Every active deal/contact extracted in a batch re-lands its full property history (capped at 20 revisions for deals, 45 for contacts) and current associations in that batch.
   - **Downstream staging deduplication keys**:
     - CRM objects (`companies`, `contacts`, `deals`, `calls`, `meetings`): dedupe by `<object>_id` using `ORDER BY updated_at DESC, _extracted_at DESC, archived DESC`.
     - Reference tables (`owners`, `pipeline_stages`, `property_definitions`): dedupe by natural PK using `ORDER BY _extracted_at DESC`.
     - Property histories (`deal_stage_history`, `contact_lifecycle_history`): dedupe by `(deal_id, entered_at, stage)` / `(contact_id, entered_at, lifecyclestage)` using `ORDER BY _extracted_at DESC`.
     - Deal associations (`deal_company_associations`, `deal_contact_associations`): keep rows from the latest `_extracted_at` batch per `deal_id`, deduplicating on `(deal_id, company_id, type_id)` / `(deal_id, contact_id, type_id)`.
7. **Hard Deletes**: HubSpot soft-deletes (Recycle Bin) are captured via `archived=true` list sweeps (`archived`, `archived_at`). Permanent GDPR purges remove records from both active and archived endpoints and are a documented source limitation.
8. **Synthetic Data & Fictional Domains**: All synthetic entities, people, companies, and figures are 100% fictional. All synthetic and test domains use RFC 2606 reserved `.example` domains (`quillfield.example` for Quillfield Software owners; `<company-slug>.example` for customer companies and contact emails).

---

## Summary of Landed Tables (12 Tables)

| Table | Load Pattern | HubSpot `2026-09` Endpoint(s) | Natural Primary Key | Incremental Cursor |
| --- | --- | --- | --- | --- |
| `owners` | Full refresh (`archived=false` + `true`) | `GET /crm/owners/2026-09` | `owner_id` | Full refresh |
| `pipeline_stages` | Full refresh | `GET /crm/pipelines/2026-09/deals` | `(pipeline_id, stage_id)` | Full refresh |
| `property_definitions` | Full refresh (5 CRM objects) | `GET /crm/properties/2026-09/{obj}` | `(object_type, property_name, option_value)` | Full refresh |
| `companies` | Incremental Search + archived sweep | `POST /crm/objects/2026-09/companies/search`, `GET .../companies?archived=true` | `company_id` | `hs_lastmodifieddate` |
| `contacts` | Incremental Search + archived sweep | `POST /crm/objects/2026-09/contacts/search`, `GET .../contacts?archived=true` | `contact_id` | `lastmodifieddate` |
| `deals` | Incremental Search + archived sweep | `POST /crm/objects/2026-09/deals/search`, `GET .../deals?archived=true` | `deal_id` | `hs_lastmodifieddate` |
| `deal_stage_history` | Batch read (chunks of 50) for active extracted deals | `POST /crm/objects/2026-09/deals/batch/read` (`propertiesWithHistory=["dealstage"]`) | `(deal_id, entered_at, stage)` | Driven by active `deals` in batch |
| `contact_lifecycle_history` | Batch read (chunks of 50) for active extracted contacts | `POST /crm/objects/2026-09/contacts/batch/read` (`propertiesWithHistory=["lifecyclestage"]`) | `(contact_id, entered_at, lifecyclestage)` | Driven by active `contacts` in batch |
| `deal_company_associations` | Associations batch read (chunks of 1,000) for active deals | `POST /crm/associations/2026-09/deals/companies/batch/read` | `(deal_id, company_id, type_id)` | Driven by active `deals` in batch |
| `deal_contact_associations` | Associations batch read (chunks of 1,000) for active deals | `POST /crm/associations/2026-09/deals/contacts/batch/read` | `(deal_id, contact_id, type_id)` | Driven by active `deals` in batch |
| `calls` | Incremental Search + archived sweep | `POST /crm/objects/2026-09/calls/search`, `GET .../calls?archived=true` | `call_id` | `hs_lastmodifieddate` |
| `meetings` | Incremental Search + archived sweep | `POST /crm/objects/2026-09/meetings/search`, `GET .../meetings?archived=true` | `meeting_id` | `hs_lastmodifieddate` |

---

## Table Schemas

### 1. `owners`

Sales representatives and team assignments (full refresh across active and archived owners).

| Column | PyArrow Type | Nullable | Notes |
| --- | --- | --- | --- |
| `owner_id` | `string` | No | PK; matches `hubspot_owner_id` on CRM objects |
| `email` | `string` | Yes | Rep email (`<first>.<last>@quillfield.example` in synthetic data) |
| `first_name` | `string` | Yes | First name |
| `last_name` | `string` | Yes | Last name |
| `user_id` | `int64` | Yes | HubSpot user ID (`NULL` for archived owners) |
| `team_id` | `string` | Yes | Primary team ID (`team_smb`, `team_mm`, `team_exp`) |
| `team_name` | `string` | Yes | Primary team name (`SMB`, `Mid-Market`, `Expansion`) |
| `archived` | `bool` | No | `true` for deactivated/former reps |
| `created_at` | `timestamp[us]` | Yes | Naive UTC |
| `updated_at` | `timestamp[us]` | Yes | Naive UTC |
| `_extracted_at` | `timestamp[us]` | No | Batch extraction timestamp (naive UTC) |
| `_batch_id` | `string` | No | Immutable Parquet batch identifier |

### 2. `pipeline_stages`

Flattened deal pipelines and stages (`pipeline x stage`).

| Column | PyArrow Type | Nullable | Notes |
| --- | --- | --- | --- |
| `pipeline_id` | `string` | No | Composite PK (`default`, `renewals_expansion`) |
| `pipeline_label` | `string` | No | Human label (`New Business`, `Renewals & Expansion`) |
| `pipeline_display_order` | `int32` | No | Display ordering |
| `pipeline_archived` | `bool` | No | Archived flag |
| `stage_id` | `string` | No | Composite PK (e.g. `appointmentscheduled`, `closedwon`, `closedlost`) |
| `stage_label` | `string` | No | Human stage label |
| `stage_display_order` | `int32` | No | Ordering within pipeline |
| `probability` | `decimal128(18, 2)` | Yes | Parsed from `metadata.probability` (`0.00` to `1.00`) |
| `is_closed` | `bool` | No | From `metadata.isClosed`; falls back to `probability IN (0.00, 1.00)` |
| `is_won` | `bool` | No | `is_closed AND probability = 1.00` |
| `stage_archived` | `bool` | No | Archived flag |
| `created_at` | `timestamp[us]` | Yes | Naive UTC |
| `updated_at` | `timestamp[us]` | Yes | Naive UTC |
| `_extracted_at` | `timestamp[us]` | No | Naive UTC |
| `_batch_id` | `string` | No | Batch identifier |

### 3. `property_definitions`

Schema metadata and flattened enumeration options for `companies`, `contacts`, `deals`, `calls`, and `meetings`. Enum option rows drive `accepted_values` verification in dbt.

| Column | PyArrow Type | Nullable | Notes |
| --- | --- | --- | --- |
| `object_type` | `string` | No | Composite PK (`companies`, `contacts`, `deals`, `calls`, `meetings`) |
| `property_name` | `string` | No | Composite PK |
| `property_label` | `string` | Yes | UI display label |
| `property_type` | `string` | Yes | `enumeration`, `string`, `number`, `datetime`, etc. |
| `field_type` | `string` | Yes | `select`, `text`, `number`, `date`, etc. |
| `group_name` | `string` | Yes | HubSpot property group |
| `option_value` | `string` | No | Composite PK; enum internal value (`""` for non-enum properties) |
| `option_label` | `string` | Yes | Enum human label |
| `option_display_order` | `int32` | Yes | Enum ordering |
| `option_hidden` | `bool` | No | Whether option is hidden in UI |
| `archived` | `bool` | No | Property archived flag |
| `_extracted_at` | `timestamp[us]` | No | Naive UTC |
| `_batch_id` | `string` | No | Batch identifier |

### 4. `companies`

| Column | PyArrow Type | Nullable | Notes |
| --- | --- | --- | --- |
| `company_id` | `string` | No | PK |
| `name` | `string` | Yes | Company name |
| `domain` | `string` | Yes | Website domain (`<company-slug>.example` in synthetic data) |
| `industry` | `string` | Yes | Field-service vertical |
| `country` | `string` | Yes | LATAM country |
| `city` | `string` | Yes | City |
| `annualrevenue` | `string` | Yes | Raw HubSpot string (cast to `decimal(18,2)` in staging; may be `""`) |
| `numberofemployees` | `string` | Yes | Raw HubSpot string (cast to `int` in staging; may be `""` or padded) |
| `lifecyclestage` | `string` | Yes | Company lifecycle stage |
| `hubspot_owner_id` | `string` | Yes | FK -> `owners.owner_id` |
| `createdate` | `string` | Yes | Raw property timestamp (ISO-8601 `Z` or ms-epoch string) |
| `hs_lastmodifieddate` | `string` | Yes | Incremental cursor property |
| `created_at` | `timestamp[us]` | Yes | Parsed record envelope `createdAt` (naive UTC) |
| `updated_at` | `timestamp[us]` | Yes | Parsed record envelope `updatedAt` (naive UTC) |
| `archived` | `bool` | No | Soft-delete flag from archived sweep |
| `archived_at` | `timestamp[us]` | Yes | Naive UTC when `archived = true` |
| `_extracted_at` | `timestamp[us]` | No | Naive UTC |
| `_batch_id` | `string` | No | Batch identifier |

### 5. `contacts`

Note: Contacts use `lastmodifieddate` (not `hs_lastmodifieddate`) as the HubSpot Search API incremental cursor.

| Column | PyArrow Type | Nullable | Notes |
| --- | --- | --- | --- |
| `contact_id` | `string` | No | PK |
| `email` | `string` | Yes | Raw email (`@<company-slug>.example` in synthetic data; may have mixed casing/spaces) |
| `firstname` | `string` | Yes | First name |
| `lastname` | `string` | Yes | Last name |
| `jobtitle` | `string` | Yes | Job title |
| `lifecyclestage` | `string` | Yes | `subscriber`, `lead`, `marketingqualifiedlead`, `salesqualifiedlead`, `opportunity`, `customer`, `evangelist`, `other` |
| `hs_lead_status` | `string` | Yes | `NEW`, `OPEN`, `IN_PROGRESS`, `OPEN_DEAL`, `UNQUALIFIED`, `ATTEMPTED_TO_CONTACT`, `CONNECTED`, `BAD_TIMING` |
| `hs_analytics_source` | `string` | Yes | Verified HubSpot internal enums: `ORGANIC_SEARCH`, `PAID_SEARCH`, `EMAIL_MARKETING`, `SOCIAL_MEDIA`, `REFERRALS`, `OTHER_CAMPAIGNS`, `DIRECT_TRAFFIC`, `PAID_SOCIAL`, `OFFLINE` (note: HubSpot's newer `"AI Referrals"` label has an unverified internal enum value and is omitted from synthetic data; live extraction reads options dynamically from `/crm/properties/2026-09/contacts`) |
| `hubspot_owner_id` | `string` | Yes | FK -> `owners.owner_id` |
| `associatedcompanyid` | `string` | Yes | Primary company ID (nullable) |
| `createdate` | `string` | Yes | Raw property timestamp |
| `lastmodifieddate` | `string` | Yes | Incremental cursor property (contacts-specific name) |
| `created_at` | `timestamp[us]` | Yes | Naive UTC |
| `updated_at` | `timestamp[us]` | Yes | Naive UTC |
| `archived` | `bool` | No | Soft-delete flag |
| `archived_at` | `timestamp[us]` | Yes | Naive UTC |
| `_extracted_at` | `timestamp[us]` | No | Naive UTC |
| `_batch_id` | `string` | No | Batch identifier |

### 6. `deals`

| Column | PyArrow Type | Nullable | Notes |
| --- | --- | --- | --- |
| `deal_id` | `string` | No | PK |
| `dealname` | `string` | Yes | Deal title |
| `pipeline` | `string` | Yes | FK -> `pipeline_stages.pipeline_id` |
| `dealstage` | `string` | Yes | Current stage ID; FK -> `pipeline_stages.stage_id` |
| `dealtype` | `string` | Yes | `newbusiness` or `existingbusiness` |
| `amount` | `string` | Yes | Raw HubSpot string in USD (cast to `decimal(18,2)` in staging; open deals may be `""` or padded) |
| `deal_currency_code` | `string` | Yes | `USD` |
| `closedate` | `string` | Yes | Raw property timestamp (ISO-8601 `Z`, ms-epoch, or `""` on open deals) |
| `createdate` | `string` | Yes | Raw property timestamp |
| `hs_lastmodifieddate` | `string` | Yes | Incremental cursor property |
| `hubspot_owner_id` | `string` | Yes | FK -> `owners.owner_id` (may change across batches) |
| `hs_closed_lost_reason` | `string` | Yes | Populated for closed-lost deals |
| `created_at` | `timestamp[us]` | Yes | Naive UTC |
| `updated_at` | `timestamp[us]` | Yes | Naive UTC |
| `archived` | `bool` | No | Soft-delete flag |
| `archived_at` | `timestamp[us]` | Yes | Naive UTC |
| `_extracted_at` | `timestamp[us]` | No | Naive UTC |
| `_batch_id` | `string` | No | Batch identifier |

### 7. `deal_stage_history`

Extracted via `POST /crm/objects/2026-09/deals/batch/read` with `propertiesWithHistory=["dealstage"]` in chunks of at most 50 **active (non-archived)** deal IDs returned by incremental Search. Each batch re-lands the full available revision list per active deal (HubSpot retains up to 20 revisions per deal property on Free CRM; Free accounts also do not expose calculated `hs_v2_date_entered_*` properties).

| Column | PyArrow Type | Nullable | Notes |
| --- | --- | --- | --- |
| `deal_id` | `string` | No | Composite PK; FK -> `deals.deal_id` |
| `stage` | `string` | No | Composite PK; stage ID entered |
| `entered_at` | `timestamp[us]` | No | Composite PK; naive UTC transition timestamp |
| `source_type` | `string` | Yes | e.g. `CRM_UI`, `AUTOMATION_PLATFORM`, `API` |
| `source_id` | `string` | Yes | Workflow / integration ID if applicable |
| `updated_by_user_id` | `int64` | Yes | HubSpot user ID who triggered the change |
| `_extracted_at` | `timestamp[us]` | No | Naive UTC |
| `_batch_id` | `string` | No | Batch identifier |

### 8. `contact_lifecycle_history`

Extracted via `POST /crm/objects/2026-09/contacts/batch/read` with `propertiesWithHistory=["lifecyclestage"]` in chunks of at most 50 **active (non-archived)** contact IDs returned by incremental Search. Each batch re-lands the full available revision list per active contact (HubSpot retains up to 45 revisions per contact property).

| Column | PyArrow Type | Nullable | Notes |
| --- | --- | --- | --- |
| `contact_id` | `string` | No | Composite PK; FK -> `contacts.contact_id` |
| `lifecyclestage` | `string` | No | Composite PK; lifecycle stage entered |
| `entered_at` | `timestamp[us]` | No | Composite PK; naive UTC transition timestamp |
| `source_type` | `string` | Yes | e.g. `CRM_UI`, `AUTOMATION_PLATFORM` |
| `source_id` | `string` | Yes | Workflow / integration ID |
| `updated_by_user_id` | `int64` | Yes | HubSpot user ID |
| `_extracted_at` | `timestamp[us]` | No | Naive UTC |
| `_batch_id` | `string` | No | Batch identifier |

### 9. `deal_company_associations`

Extracted via `POST /crm/associations/2026-09/deals/companies/batch/read` in chunks of up to 1,000 **active (non-archived)** deal IDs. Each batch re-lands the current company associations for every active deal extracted in that batch.

| Column | PyArrow Type | Nullable | Notes |
| --- | --- | --- | --- |
| `deal_id` | `string` | No | Composite PK; FK -> `deals.deal_id` |
| `company_id` | `string` | No | Composite PK; FK -> `companies.company_id` |
| `type_id` | `int32` | No | Composite PK; `5` = Primary deal-to-company, `341` = Unlabeled |
| `label` | `string` | Yes | Association label (`Primary` or `NULL`) |
| `category` | `string` | No | `HUBSPOT_DEFINED` or `USER_DEFINED` |
| `is_primary` | `bool` | No | `true` when `type_id = 5` |
| `_extracted_at` | `timestamp[us]` | No | Naive UTC |
| `_batch_id` | `string` | No | Batch identifier |

### 10. `deal_contact_associations`

Extracted via `POST /crm/associations/2026-09/deals/contacts/batch/read` in chunks of up to 1,000 **active (non-archived)** deal IDs. Each batch re-lands the current contact associations for every active deal extracted in that batch.

| Column | PyArrow Type | Nullable | Notes |
| --- | --- | --- | --- |
| `deal_id` | `string` | No | Composite PK; FK -> `deals.deal_id` |
| `contact_id` | `string` | No | Composite PK; FK -> `contacts.contact_id` |
| `type_id` | `int32` | No | Composite PK; `3` = HubSpot default Deal to Contact |
| `label` | `string` | Yes | Optional buying-role label |
| `category` | `string` | No | `HUBSPOT_DEFINED` or `USER_DEFINED` |
| `_extracted_at` | `timestamp[us]` | No | Naive UTC |
| `_batch_id` | `string` | No | Batch identifier |

### 11. `calls`

| Column | PyArrow Type | Nullable | Notes |
| --- | --- | --- | --- |
| `call_id` | `string` | No | PK |
| `hs_timestamp` | `string` | Yes | Raw call timestamp property (ISO-8601 `Z` or ms-epoch) |
| `hs_call_title` | `string` | Yes | Call subject |
| `hs_call_direction` | `string` | Yes | `INBOUND` or `OUTBOUND` |
| `hs_call_disposition` | `string` | Yes | Official HubSpot disposition GUIDs mapped via `property_definitions`: `f240bbac-87c9-4f6e-bf70-924b57d47db7` (Connected), `a4c4c377-d246-4b32-a13b-75a56a4cd0ff` (Left live message), `b2cf5968-551e-4856-9783-52b3da59a7d0` (Left voicemail), `73a0d17f-1163-4015-bdd5-ec830791da20` (No answer), `9d9162e7-6cf3-4944-bf63-4dff82258764` (Busy), `17b47fee-58de-441e-a44c-c6300d46f273` (Wrong number) |
| `hs_call_duration` | `string` | Yes | Raw duration in **milliseconds** as string (may be `""`) |
| `hs_call_status` | `string` | Yes | `COMPLETED`, `CANCELED`, `NO_ANSWER`, `BUSY`, `FAILED` |
| `hubspot_owner_id` | `string` | Yes | FK -> `owners.owner_id` |
| `hs_lastmodifieddate` | `string` | Yes | Incremental cursor property |
| `created_at` | `timestamp[us]` | Yes | Naive UTC |
| `updated_at` | `timestamp[us]` | Yes | Naive UTC |
| `archived` | `bool` | No | Soft-delete flag |
| `archived_at` | `timestamp[us]` | Yes | Naive UTC |
| `_extracted_at` | `timestamp[us]` | No | Naive UTC |
| `_batch_id` | `string` | No | Batch identifier |

### 12. `meetings`

| Column | PyArrow Type | Nullable | Notes |
| --- | --- | --- | --- |
| `meeting_id` | `string` | No | PK |
| `hs_timestamp` | `string` | Yes | Raw meeting timestamp property |
| `hs_meeting_title` | `string` | Yes | Meeting subject |
| `hs_meeting_outcome` | `string` | Yes | `SCHEDULED`, `COMPLETED`, `RESCHEDULED`, `NO_SHOW`, `CANCELED` |
| `hs_meeting_start_time` | `string` | Yes | Raw ISO-8601 `Z` string |
| `hs_meeting_end_time` | `string` | Yes | Raw ISO-8601 `Z` string |
| `hubspot_owner_id` | `string` | Yes | FK -> `owners.owner_id` |
| `hs_lastmodifieddate` | `string` | Yes | Incremental cursor property |
| `created_at` | `timestamp[us]` | Yes | Naive UTC |
| `updated_at` | `timestamp[us]` | Yes | Naive UTC |
| `archived` | `bool` | No | Soft-delete flag |
| `archived_at` | `timestamp[us]` | Yes | Naive UTC |
| `_extracted_at` | `timestamp[us]` | No | Naive UTC |
| `_batch_id` | `string` | No | Batch identifier |

---

## Deliberate Data-Quality Traps in Synthetic Landing

The deterministic generator (`python -m ingestion synth`, default seed `20260901`) emits 3 batches (`20261130T235959Z_initial`, `20261203T180000Z_inc01`, `20261206T180000Z_inc02`) shaped identically to live `extract.py` output (zero duplicate PKs inside any batch file; full property histories and current associations re-landed for every active deal/contact in each batch; realistic 10-minute lookback overlap re-extraction rows) containing realistic HubSpot quirks that `dbt` staging and intermediate models must handle:

1. **Numeric properties as strings with blanks & whitespace**: `deals.amount`, `companies.annualrevenue`, `companies.numberofemployees`, and `calls.hs_call_duration` land as strings, including `""` empty strings (~2-2.5% on non-won rows) and leading/trailing spaces (~1-1.5%).
2. **Date properties with `Z` timezone, ms-epoch strings, and blanks**: `createdate`, `closedate`, and `hs_timestamp` mix ISO-8601 `Z` strings with ~3% millisecond-epoch numeric strings and ~2% empty strings on open deals (closed-won deals always carry valid `closedate` and `amount`).
3. **Deals without a company**: ~3% of new-business deals intentionally have no row in `deal_company_associations`; ~5% carry both a primary (`type_id=5`) and an unlabeled secondary (`type_id=341`) company association.
4. **Duplicate contacts by email casing/whitespace**: ~1.5% of contacts share an existing RFC 2606 `.example` email with altered case and surrounding spaces (e.g. `"  MARIA.SILVA@SOLISHVAC.EXAMPLE "`).
5. **Cross-batch CDC updates & realistic 10-minute overlap re-extraction**: Incremental batches contain modified records (stage transitions, contact lifecycle progressions, slipped `closedate`, mid-deal `hubspot_owner_id` reassignments), brand-new records, and unchanged overlap rows whose `updated_at` falls inside the 10-minute lookback window before the previous batch's watermark (re-landed with identical `updated_at` and newer `_extracted_at`). Every active deal and contact in each batch re-lands its full property history (capped at 20 / 45 revisions) and current deal associations.
6. **Archived / soft-deleted records**: Former rep `owner_id="115"` has `archived=true` and `user_id=NULL`; incremental batches include archived deals and contacts (`archived=true`, populated `archived_at`) re-emitted on subsequent recycle-bin sweeps and excluded from history and association batch reads.
7. **Non-linear deal stage trajectories**: `deal_stage_history` includes skipped stages (~12%), backward stage moves (~10%), and re-opened deals transitioning out of `closedlost` (~3% + 2 explicit batch-3 re-opens).
