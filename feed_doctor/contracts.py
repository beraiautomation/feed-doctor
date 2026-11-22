"""What each partner promises to send. The pipeline checks every file against these."""

from __future__ import annotations

from dataclasses import dataclass

import polars as pl


@dataclass(frozen=True)
class Contract:
    partner: str
    fmt: str  # "csv" or "jsonl"
    dataset: str
    key: str
    columns: dict[str, pl.DataType]
    updated_col: str
    time_cols: tuple[str, ...] = ()
    # True when each day's file is the full truth for that day (labs, encounters). Rows the partner
    # drops in a resend are then removed. Patients are a running list, so they are never removed.
    day_scoped: bool = True


# A small reference list of LOINC lab codes the labs partner is allowed to send.
LOINC = {
    "2345-7": ("Glucose", "mg/dL"),
    "718-7": ("Hemoglobin", "g/dL"),
    "2160-0": ("Creatinine", "mg/dL"),
    "4548-4": ("Hemoglobin A1c", "%"),
    "2093-3": ("Cholesterol", "mg/dL"),
    "6690-2": ("WBC count", "10*3/uL"),
}

CONTRACTS = {
    "northside": Contract(
        partner="northside", fmt="csv", dataset="patients", key="patient_id",
        columns={"patient_id": pl.String, "mrn": pl.String, "birth_date": pl.Date,
                 "sex": pl.String, "zip": pl.String, "updated_at": pl.Datetime("us", "UTC")},
        updated_col="updated_at", time_cols=("updated_at",), day_scoped=False,
    ),
    "riverlab": Contract(
        partner="riverlab", fmt="csv", dataset="labs", key="result_id",
        columns={"result_id": pl.String, "patient_id": pl.String, "loinc_code": pl.String,
                 "value": pl.Float64, "unit": pl.String, "collected_at": pl.Datetime("us", "UTC")},
        updated_col="collected_at", time_cols=("collected_at",),
    ),
    "metroclinic": Contract(
        partner="metroclinic", fmt="jsonl", dataset="encounters", key="encounter_id",
        columns={"encounter_id": pl.String, "patient_id": pl.String, "type": pl.String,
                 "status": pl.String, "start": pl.Datetime("us", "UTC"), "end": pl.Datetime("us", "UTC")},
        updated_col="start", time_cols=("start", "end"),
    ),
}

PARTNERS = tuple(CONTRACTS)
