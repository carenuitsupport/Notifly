
# main.py

from log_manager.setup import get_logger, setup_logging
import sys

from db_connector import (
    fetch_medicare_rate_mismatch_data,
    fetch_multiplan_terminated_providers,
    complete_multiplan_terminated_providers_notification,
)

from onedrive_uploader import upload_to_onedrive

from pipeline_utils import (
    safe_fetch,
    build_medicare_payload,
    build_terminated_payload,
    upload_with_retry,
)


setup_logging()
logger = get_logger(__name__)


def main():

    # Multiplan stored procedures and watermark table reside in SECUR_STAGE.
    database_name = "SECUR_STAGE"

    # ------------------------------------------------------------------
    # MEDICARE RATE MISMATCH
    # ------------------------------------------------------------------

    # logger.info("Fetching Medicare rate mismatch data...")
    # medicare_rows = safe_fetch(
    #     fetch_medicare_rate_mismatch_data,
    #     "SECUR_INSIGHTS",
    #     "Medicare rate mismatch",
    # )

    # ------------------------------------------------------------------
    # MULTIPLAN TERMINATED PROVIDERS
    # ------------------------------------------------------------------

    logger.info(
        "Starting Multiplan terminated provider notification process..."
    )

    # STEP 1: Execute extraction procedure.
    terminated_rows, previous_watermark, run_through = (
        fetch_multiplan_terminated_providers(database_name)
    )

    logger.info(
        "Extracted %d terminated provider records.",
        len(terminated_rows),
    )

    logger.info("Previous watermark: %s", previous_watermark)
    logger.info("Execution cutoff: %s", run_through)

    # STEP 2: Prepare and upload the notification file.
    if terminated_rows:

        logger.info(
            "Preparing Terminated Providers payload (%d rows)...",
            len(terminated_rows),
        )

        terminated_payload = build_terminated_payload(terminated_rows)

        if not terminated_payload:
            raise RuntimeError(
                "Extraction returned records, but payload generation returned empty."
            )

        logger.info(
            "Uploading Terminated Providers payload to OneDrive..."
        )

        # STEP 3: Upload with retry.
        # If all attempts fail, an exception is raised.
        # The watermark will NOT be advanced.
        upload_with_retry(
            upload_to_onedrive,
            terminated_payload,
            sheet_name="TerminatedProviders",
            filename="MultiplanTerminatedProviders",
            folder_path=(
                "General/SECUR - Central Operations Management Hub/"
                "Claims File Exchange & Audit Oversight/Audit Reports/"
                "Multiplan Terminated Providers"
            ),
        )
        logger.info(
            "Multiplan terminated provider upload completed successfully."
        )

    else:
        logger.info(
            "No new terminated provider records found. "
            "No upload is necessary."
        )

    # STEP 4: Advance watermark.
    # Reached only after a successful upload or a successful empty extraction.
    logger.info("Completing Multiplan notification and advancing watermark...")

    complete_multiplan_terminated_providers_notification(
        database_name,
        previous_watermark,
        run_through,
    )

    logger.info(
        "Multiplan terminated provider notification process completed successfully."
    )


if __name__ == "__main__":
    try:
        main()

    except KeyboardInterrupt:
        logger.warning("Interrupted by user.")
        sys.exit(130)

    except Exception:
        logger.exception("Fatal error in main.")
        sys.exit(1)
