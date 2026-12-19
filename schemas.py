from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

FoodTiming = Literal["AF", "BF", "WITH_FOOD", "ANY"]
StatusType = Literal["VERIFIED", "PARTIALLY_DISPENSED", "DISPENSED"]


class MedicineEntry(BaseModel):
    model_config = ConfigDict(extra="ignore")

    name: str = Field(..., min_length=1)
    generic: str | None = None
    dosage_form: str | None = None
    strength: str | None = None
    morning: float | int | str | None = None
    afternoon: float | int | str | None = None
    night: float | int | str | None = None
    frequency_override: str | None = None
    exact_interval: str | None = None
    dose_unit: str | None = None
    food_timing: FoodTiming | str | None = None
    duration_days: int | float | str | None = None
    notes: str | None = None

    @field_validator("name")
    @classmethod
    def strip_name(cls, v: str) -> str:
        v = (v or "").strip()
        if not v:
            raise ValueError("Medicine name is required")
        return v


class PrescriptionPayload(BaseModel):
    model_config = ConfigDict(extra="ignore")

    patient_name: str | None = None
    patient_phone: str | None = None
    patient_address: str | None = None
    age: str | int | None = None
    gender: str | None = None
    doctor_name: str | None = None
    clinic_name: str | None = None
    clinic_id: str | None = None
    rx_date: str | None = None
    diagnosis: str | None = None
    advice: str | None = None
    medicines: list[MedicineEntry] = Field(default_factory=list)
    confirmed_by_human: bool = False


class PrescriptionVerifyRequest(PrescriptionPayload):
    pass


class CustomMedicineRequest(BaseModel):
    model_config = ConfigDict(extra="ignore")

    name: str = Field(..., min_length=1)
    generic: str | None = None
    category: str | None = None
    manufacturer: str | None = None
    med_type: str | None = None
    pack_size_label: str | None = None
    default_form: str | None = None
    strengths: list[str] | str | None = None
    composition_raw: str | None = None
    price_inr: float | None = None


class DispenseItemRequest(BaseModel):
    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    item_id: int | None = Field(default=None)
    medicine_id: int | None = Field(default=None)  # alias accepted
    qty_dispensed: float

    def resolved_item_id(self) -> int | None:
        return self.item_id if self.item_id is not None else self.medicine_id


class DispenseRequest(BaseModel):
    model_config = ConfigDict(extra="ignore")
    note: str | None = None
    pharmacist_confirmed: bool = False
    pharmacy_id: str | None = "PHARMACY-A"
    pharmacy_name: str | None = ""
    items: list[DispenseItemRequest] | None = None


class TemplatePayload(BaseModel):
    model_config = ConfigDict(extra="ignore")
    name: str = Field(..., min_length=1)
    category: str | None = None
    medicines: list[MedicineEntry] = Field(default_factory=list)


class TemplateUpdatePayload(BaseModel):
    model_config = ConfigDict(extra="ignore")
    name: str | None = None
    category: str | None = None
    medicines: list[MedicineEntry] | None = None
