
import configparser
import os
import sys

import pyodbc

from log_manager.setup import get_logger

logger = get_logger(__name__)


def _config_path() -> str:
    if getattr(sys, "frozen", False):
        base_dir = os.path.dirname(sys.executable)
    else:
        base_dir = os.path.dirname(os.path.abspath(__file__))

    return os.path.join(base_dir, "config.ini")


def get_sql_credentials():
    config = configparser.ConfigParser()
    path = _config_path()

    logger.info("Loading SQL credentials from %s", path)

    read_files = config.read(path)

    if not read_files:
        logger.warning("config.ini could not be read from %s", path)

    return config["SQL_Credentials"]


def connect_to_sql(database_name):
    credentials = get_sql_credentials()

    conn_str = (
        f'DRIVER={credentials["driver"]};'
        f'SERVER={credentials["server"]};'
        f'UID={credentials["sql_uid"]};'
        f'PWD={credentials["sql_pwd"]};'
        f'DATABASE={database_name}'
    )

    return pyodbc.connect(conn_str)


def fetch_medicare_rate_mismatch_data(database_name):
    query = """
        SELECT
            [ProviderType],
            [NPI],
            [LocationTaxId],
            [Medicare_Allowable_Rate_From_MIRRA],
            [Medicare_Allowable_Rate_From_SECUR],
            [Facility_Medicare_Allowable_Rate_From_SECUR]
        FROM [Sharepoint].[MedicareRateMismatchNotification_VW];
    """

    conn = connect_to_sql(database_name)

    try:
        cursor = conn.cursor()
        cursor.execute(query)
        return cursor.fetchall()
    finally:
        conn.close()


def fetch_multiplan_terminated_providers(database_name):
    """
    Execute the watermark-based extraction procedure.

    Returns:
        terminated_rows: Extracted provider records.
        previous_watermark: Watermark before this execution.
        run_through: Fixed cutoff captured by the procedure.

    The watermark is NOT updated by this function.
    """

    query = """
        SET NOCOUNT ON;

        DECLARE @previous_watermark DATETIME2(7);
        DECLARE @run_through DATETIME2(7);

        EXEC Ops.usp_multiplan_terminated_providers_notification
            @last_successful_received_date = @previous_watermark OUTPUT,
            @run_through = @run_through OUTPUT;

        SELECT
            CONVERT(VARCHAR(27), @previous_watermark, 126) AS previous_watermark,
            CONVERT(VARCHAR(27), @run_through, 126) AS run_through;
    """

    conn = connect_to_sql(database_name)

    try:
        cursor = conn.cursor()
        cursor.execute(query)

        terminated_rows = []
        previous_watermark = None
        run_through = None

        # Process all result sets returned by SQL Server.
        while True:
            if cursor.description:
                column_names = [
                    column[0] for column in cursor.description
                ]

                normalized_names = {
                    name.lower(): name for name in column_names
                }

                # Capture the final watermark metadata result set.
                if (
                    "previous_watermark" in normalized_names
                    and "run_through" in normalized_names
                ):
                    metadata = cursor.fetchone()

                    if metadata:
                        previous_watermark = metadata[0]
                        run_through = metadata[1]

                # Capture the provider extraction result set.
                elif "npi" in normalized_names:
                    terminated_rows.extend(cursor.fetchall())

            if not cursor.nextset():
                break

        if previous_watermark is None or run_through is None:
            raise RuntimeError(
                "Extraction procedure did not return the required watermark metadata."
            )

        logger.info(
            "Multiplan extraction returned %d records.",
            len(terminated_rows),
        )
        logger.info("Previous watermark: %s", previous_watermark)
        logger.info("Execution cutoff: %s", run_through)

        return terminated_rows, previous_watermark, run_through

    except Exception:
        logger.exception("Multiplan terminated provider extraction failed.")
        raise

    finally:
        conn.close()


def complete_multiplan_terminated_providers_notification(
    database_name,
    previous_watermark,
    run_through,
):
    """
    Advance the watermark after successful downstream processing.

    This function must only be called after the SharePoint upload succeeds,
    or after a successful extraction containing zero records.
    """

    conn = connect_to_sql(database_name)

    try:
        cursor = conn.cursor()

        cursor.execute(
            """
            EXEC Ops.usp_complete_multiplan_terminated_providers_notification
                @previous_watermark = ?,
                @run_through = ?;
            """,
            previous_watermark,
            run_through,
        )

        conn.commit()

        logger.info(
            "Multiplan watermark successfully advanced to %s.",
            run_through,
        )

    except Exception:
        conn.rollback()
        logger.exception("Failed to complete Multiplan notification watermark.")
        raise

    finally:
        conn.close()

