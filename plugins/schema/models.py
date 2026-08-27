"""
Pydantic models mirroring LIMS JSON schemas in this directory.
Used for validation and typed access after schema validation.
"""
from __future__ import annotations

from pydantic import BaseModel, Field

class TransferInfo(BaseModel):
    type: str
    endpoint: str
    username: str | None = None
    password: str | None = None
    path: str | None = None


class ReadLength(BaseModel):
    paired_end: bool = Field(alias="pairedEnd")
    length: int

    class Config:
        populate_by_name = True


class Deliverables(BaseModel):
    type: list[str] | None = None
    transfer_info: TransferInfo | None = Field(None, alias="transferInfo")
    read_length: ReadLength | None = Field(None, alias="readLength")

    class Config:
        populate_by_name = True


class OrderInfo(BaseModel):
    processing_type: str = Field(alias="processingType")
    number_of_samples: int = Field(alias="numberOfSamples")
    deliverables: Deliverables | None = None
    application: str | None = None
    custom_order_requests: list[str] | None = Field(None, alias="customOrderRequests")
    data_retention: str | None = Field(None, alias="dataRetention")
    directory_structure: str | None = Field(None, alias="directoryStructure")

    class Config:
        populate_by_name = True


class SampleInfoOrder(BaseModel):
    sample_name: list[str] = Field(alias="sampleName")
    sample_id: list[str] = Field(alias="sampleId")
    sample_status: list[str] = Field(alias="sampleStatus")

    class Config:
        populate_by_name = True


class LibInfoOrder(BaseModel):
    lib_id: list[str] = Field(alias="libId")
    lib_name: list[str] | None = Field(None, alias="libName")
    lib_status: list[str] = Field(alias="libStatus")

    class Config:
        populate_by_name = True


class DeliverablesInfoData(BaseModel):
    order_info: OrderInfo = Field(alias="orderInfo")
    lib_info: LibInfoOrder = Field(alias="libInfo")
    sample_info: SampleInfoOrder | None = Field(None, alias="sampleInfo")

    class Config:
        populate_by_name = True


class DeliverablesInfoPayload(BaseModel):
    data: DeliverablesInfoData


class DeliverablesStatus(BaseModel):
    type: list[str]
    status: list[str]
    path: str
    size: int
    number_of_files: int = Field(alias="numberOfFiles")
    created_at: str = Field(alias="createdAt")
    updated_at: str = Field(alias="updatedAt")
    deleted_at: str | None = Field(None, alias="deletedAt")

    class Config:
        populate_by_name = True


class SampleInfoUpdate(BaseModel):
    sample_id: str = Field(alias="sampleID")
    sample_name: str = Field(alias="sampleName")
    deliverables: DeliverablesStatus = Field(alias="Deliverables")

    class Config:
        populate_by_name = True


class SampleUpdateData(BaseModel):
    sample_info: SampleInfoUpdate | None = Field(None, alias="sampleInfo")

    class Config:
        populate_by_name = True


class SampleUpdateError(BaseModel):
    message: str
    code: str
    details: str | None = None


class SampleUpdatePayload(BaseModel):
    """Webhook payload: either data or error."""
    data: SampleUpdateData | None = None
    error: SampleUpdateError | None = None
