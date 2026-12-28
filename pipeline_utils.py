
import time
from collections.abc import Iterable
from typing import Any, Callable, Dict, List, Optional

from log_manager.setup import get_logger

logger = get_logger(__name__)


def as_value(row: Any, name: str) -> Optional[Any]:
    """Return row.name or row[name] if available; else None."""
    try:
        return getattr(row, name)
    except AttributeError:
        try:
            return row[name]
        except (KeyError, TypeError):
            return None


def build_medicare_payload(rows: Iterable) -> List[Dict[str, Any]]:
    payload: List[Dict[str, Any]] = []

    for r in rows or []:
        payload.append(
            {
                "ProviderType": as_value(r, "ProviderType"),
                "NPI": as_value(r, "NPI"),
                "LocationTaxId": as_value(r, "LocationTaxId"),
                "Medicare_Allowable_Rate_From_MIRRA": as_value(
                    r, "Medicare_Allowable_Rate_From_MIRRA"
                ),
                "Medicare_Allowable_Rate_From_SECUR": as_value(
                    r, "Medicare_Allowable_Rate_From_SECUR"
                ),
                "Facility_Medicare_Allowable_Rate_From_SECUR": as_value(
                    r, "Facility_Medicare_Allowable_Rate_From_SECUR"
                ),
            }
        )

    return payload


def build_terminated_payload(rows: Iterable) -> List[Dict[str, Any]]:
    payload: List[Dict[str, Any]] = []

    for r in rows or []:
        payload.append(
            {
                "NPI": as_value(r, "NPI"),
                "FirstName": as_value(r, "FirstName"),
                "MiddleName": as_value(r, "MiddleName"),
                "LastName": as_value(r, "LastName"),
                "PrimaryAddress": as_value(r, "PrimaryAddress"),
                "AddressLine1": as_value(r, "AddressLine1"),
                "AddressLine2": as_value(r, "AddressLine2"),
                "City": as_value(r, "City"),
                "State": as_value(r, "State"),
                "ZipCode": as_value(r, "ZipCode"),
                "County": as_value(r, "County"),
                "Phone": as_value(r, "Phone"),
                "TIN": as_value(r, "TIN"),

                # Map the actual SQL column to the existing Excel header.
                "TerminationDate": as_value(r, "ProviderTerminationDate"),

                "ExtractDate": as_value(r, "ExtractDate"),
                "ReceivedDate": as_value(r, "ReceivedDate"),
                "UpdateType": as_value(r, "UpdateType"),
                "Code": as_value(r, "Code"),
                "Description": as_value(r, "Description"),

                # Actual aliases returned by the extraction procedure.
                "Is_contracted_with_Secur": as_value(
                    r, "is_contracted_with_secur"
                ),
                "Have_any_members": as_value(
                    r, "have_any_members"
                ),
            }
        )

    return payload


def safe_fetch(
    fetch_fn: Callable[[str], Iterable],
    db_name: str,
    label: str,
) -> List[Any]:
    """Fetch with error handling; returns [] on error or non-iterable result."""
    try:
        rows = fetch_fn(db_name)

        if rows is None:
            logger.warning("%s fetch returned None; treating as empty.", label)
            return []

        if not isinstance(rows, Iterable):
            logger.error(
                "%s fetch returned non-iterable of type %r; treating as empty.",
                label,
                type(rows),
            )
            return []

        return list(rows)

    except Exception:
        logger.exception("Error fetching %s.", label)
        return []



def upload_with_retry(
    upload_fn,
    data,
    *,
    max_attempts=3,
    base_delay=2,
    **kwargs,
):
    """
    Upload data with retries.

    A successful upload must return a non-empty response.
    Exceptions and unsuccessful responses trigger retries.
    """
    import time

    last_error = None

    for attempt in range(1, max_attempts + 1):
        try:
            logger.info(
                "Upload attempt %s of %s...",
                attempt,
                max_attempts,
            )

            result = upload_fn(data, **kwargs)

            if not isinstance(result, dict) or not result:
                raise RuntimeError(
                    "Upload function did not return a valid success response."
                )

            logger.info("Upload completed successfully.")
            return result

        except Exception as exc:
            last_error = exc

            logger.exception(
                "Upload attempt %s of %s failed.",
                attempt,
                max_attempts,
            )

            if attempt < max_attempts:
                delay = base_delay * (2 ** (attempt - 1))
                logger.info("Retrying upload in %s seconds...", delay)
                time.sleep(delay)

    raise RuntimeError(
        f"Upload failed after {max_attempts} attempts."
    ) from last_error
