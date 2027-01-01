"""Customer-master contract shared by the source simulator and the snapshot job."""

from __future__ import annotations

import re
from collections import Counter
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone

CUSTOMER_COLUMNS = (
    "customer_id",
    "signup_date",
    "region",
    "membership_plan",
    "acquisition_channel",
    "account_status",
    "created_at",
    "updated_at",
    "is_deleted",
)

REGIONS = ("midwest", "northeast", "south", "west")
MEMBERSHIP_PLANS = ("basic", "premium")
ACQUISITION_CHANNELS = ("employer", "organic", "paid_search", "referral")
ACCOUNT_STATUSES = ("active", "closed", "suspended")

CUSTOMER_ID_PATTERN = re.compile(r"^cus_[0-9]{8}$")
EARLIEST_SIGNUP_DATE = date(2021, 1, 1)
UTC = timezone.utc


def require_utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() != timedelta(0):
        raise ValueError("Timestamp must include a UTC offset")
    return value.astimezone(UTC)


def parse_utc_timestamp(value: str) -> datetime:
    return require_utc(datetime.fromisoformat(value.replace("Z", "+00:00")))


def format_utc_timestamp(value: datetime) -> str:
    return require_utc(value).isoformat(timespec="microseconds").replace("+00:00", "Z")


@dataclass(frozen=True)
class Customer:
    customer_id: str
    signup_date: date
    region: str
    membership_plan: str
    acquisition_channel: str
    account_status: str
    created_at: datetime
    updated_at: datetime
    is_deleted: bool

    def csv_row(self) -> dict[str, str]:
        return {
            "customer_id": self.customer_id,
            "signup_date": self.signup_date.isoformat(),
            "region": self.region,
            "membership_plan": self.membership_plan,
            "acquisition_channel": self.acquisition_channel,
            "account_status": self.account_status,
            "created_at": format_utc_timestamp(self.created_at),
            "updated_at": format_utc_timestamp(self.updated_at),
            "is_deleted": str(self.is_deleted).lower(),
        }


def validate_customers(
    customers: list[Customer],
    *,
    expected_count: int | None = None,
    snapshot_at: datetime | None = None,
) -> list[str]:
    errors: list[str] = []
    if expected_count is not None and len(customers) != expected_count:
        errors.append(
            f"ROW_COUNT_INVALID:expected={expected_count}:actual={len(customers)}"
        )
    if not customers:
        return sorted({*errors, "SNAPSHOT_EMPTY"})

    customer_ids = [customer.customer_id for customer in customers]
    duplicate_ids = sorted(
        customer_id for customer_id, count in Counter(customer_ids).items() if count > 1
    )
    if duplicate_ids:
        errors.append(f"DUPLICATE_CUSTOMER_ID:{duplicate_ids[0]}")
    if customer_ids != sorted(customer_ids):
        errors.append("CUSTOMER_ORDER_INVALID")

    normalized_snapshot_at = require_utc(snapshot_at) if snapshot_at else None
    domains = {
        "region": REGIONS,
        "membership_plan": MEMBERSHIP_PLANS,
        "acquisition_channel": ACQUISITION_CHANNELS,
        "account_status": ACCOUNT_STATUSES,
    }
    for customer in customers:
        prefix = customer.customer_id
        if not CUSTOMER_ID_PATTERN.fullmatch(customer.customer_id):
            errors.append(f"CUSTOMER_ID_INVALID:{prefix}")
        for field, allowed in domains.items():
            if getattr(customer, field) not in allowed:
                errors.append(f"VALUE_NOT_ALLOWED:{prefix}:{field}")
        try:
            created_at = require_utc(customer.created_at)
            updated_at = require_utc(customer.updated_at)
        except ValueError:
            errors.append(f"TIMESTAMP_NOT_UTC:{prefix}")
            continue
        if customer.signup_date < EARLIEST_SIGNUP_DATE:
            errors.append(f"SIGNUP_DATE_TOO_EARLY:{prefix}")
        if created_at.date() != customer.signup_date:
            errors.append(f"CREATED_AT_SIGNUP_MISMATCH:{prefix}")
        if updated_at < created_at:
            errors.append(f"UPDATE_BEFORE_CREATE:{prefix}")
        if normalized_snapshot_at and updated_at > normalized_snapshot_at:
            errors.append(f"UPDATE_AFTER_SNAPSHOT:{prefix}")
        if customer.is_deleted and customer.account_status != "closed":
            errors.append(f"DELETED_CUSTOMER_NOT_CLOSED:{prefix}")
    return sorted(set(errors))
