
"""
===============================================================================
                    BATCH 16 - PYTHON TASK 7
             SOURCE FILE VALIDATION, CLEANSING & TRANSFORMATION
                         LIFE SCIENCES DOMAIN
===============================================================================

PROJECT       : Pharmacy Order File Validation and Transformation
DELIVERABLE   : src/validate_clean_transform.py
DATABASE      : PostgreSQL
TARGET TABLE  : stg_clean_pharmacy_orders
BRANCH        : feature/file-validation-transform

-------------------------------------------------------------------------------
PROJECT OBJECTIVE
-------------------------------------------------------------------------------

To develop a configuration-driven Python data pipeline that validates
incoming pharmacy order CSV files, identifies corrupted files, cleans and
standardizes valid records, removes duplicates, quarantines records that
violate business rules, calculates commercial revenue metrics, and loads
the final clean records into PostgreSQL.

The pipeline also maintains execution logs, archives successfully processed
files, and performs a mathematical reconciliation to ensure data accuracy.

-------------------------------------------------------------------------------
PSEUDOCODE
-------------------------------------------------------------------------------

1. START the pharmacy order validation pipeline.

2. READ database, file path, and validation settings from settings.ini.

3. CREATE the required archive, rejected, output, and logs directories.

4. CONFIGURE logging to display messages in the terminal and log file.

5. CONNECT to the PostgreSQL database.

6. EXECUTE the SQL initialization script to create the target table.

7. SCAN the incoming directory for CSV files.

8. FOR each CSV file:
      a. CHECK whether its file size meets the minimum requirement.
      b. READ only the CSV header.
      c. VERIFY that all mandatory columns are available.
      d. IF validation fails, MOVE the file to the rejected directory.
      e. OTHERWISE, READ the complete CSV data.

9. COMBINE all valid CSV records.

10. STANDARDIZE text fields:
       a. Remove unwanted leading and trailing spaces.
       b. Convert text values to uppercase.

11. REPLACE missing rebate percentages with zero.

12. CONVERT mixed date formats into standard date values.

13. REMOVE duplicate order IDs while retaining the latest record.

14. CONVERT quantity, unit price, and rebate into the required data types.

15. IDENTIFY records violating business rules:
       a. Quantity less than or equal to zero.
       b. Rebate below zero or above the permitted maximum.

16. SAVE invalid records into the quarantine CSV with rejection reasons.

17. REMOVE cancelled records from the database loading dataset.

18. CALCULATE gross and net revenue for valid records.

19. TRUNCATE the staging table and LOAD clean records within a transaction.

20. MOVE successfully processed source files to the archive directory.

21. RECONCILE source, loaded, quarantined, duplicate, and cancelled counts.

22. LOG the final processing status and END the pipeline.

===============================================================================
"""

# ---------------------------------------------------------------------------
# 1. IMPORT REQUIRED LIBRARIES
# ---------------------------------------------------------------------------

import configparser
import logging
import shutil
import sys

from pathlib import Path

import pandas as pd

from sqlalchemy import create_engine, text, URL


# ---------------------------------------------------------------------------
# 2. DEFINE PROJECT ROOT AND CONFIGURATION
# ---------------------------------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[1]

CONFIG_FILE = PROJECT_ROOT / "config" / "settings.ini"

config = configparser.ConfigParser()
config.read(CONFIG_FILE)

if not config.sections():
    raise FileNotFoundError(
        f"Configuration file not found or empty: {CONFIG_FILE}"
    )

db_config = config["database"]
path_config = config["paths"]
validation_config = config["validation"]


# ---------------------------------------------------------------------------
# 3. READ DIRECTORY AND VALIDATION SETTINGS
# ---------------------------------------------------------------------------

incoming_dir = PROJECT_ROOT / path_config["incoming_dir"]
archive_dir = PROJECT_ROOT / path_config["archive_dir"]
rejected_dir = PROJECT_ROOT / path_config["rejected_dir"]

quarantine_csv = PROJECT_ROOT / path_config["quarantine_csv"]
sql_init_file = PROJECT_ROOT / path_config["sql_init_file"]
log_file = PROJECT_ROOT / path_config["log_file"]

min_file_size = validation_config.getint("min_file_size_bytes")
max_rebate = validation_config.getfloat("max_rebate_pct")

required_columns = [
    column.strip()
    for column in validation_config["required_columns"].split(",")
]


# ---------------------------------------------------------------------------
# 4. CREATE REQUIRED DIRECTORIES
# ---------------------------------------------------------------------------

for directory in [
    incoming_dir,
    archive_dir,
    rejected_dir,
    quarantine_csv.parent,
    log_file.parent
]:
    directory.mkdir(parents=True, exist_ok=True)


# ---------------------------------------------------------------------------
# 5. CONFIGURE LOGGING
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(log_file, encoding="utf-8")
    ],
    force=True
)

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# 6. CREATE POSTGRESQL DATABASE CONNECTION
# ---------------------------------------------------------------------------

database_url = URL.create(
    drivername="postgresql+psycopg2",
    username=db_config["user"],
    password=db_config["password"],
    host=db_config["host"],
    port=db_config.getint("port"),
    database=db_config["dbname"]
)

engine = create_engine(database_url)


# ---------------------------------------------------------------------------
# 7. INITIALIZE DATABASE TABLE
# ---------------------------------------------------------------------------

def initialize_database():

    if not sql_init_file.exists():
        raise FileNotFoundError(
            f"SQL initialization file not found: {sql_init_file}"
        )

    sql_query = sql_init_file.read_text(encoding="utf-8")

    with engine.begin() as connection:
        connection.exec_driver_sql(sql_query)

    logger.info("Database table initialized successfully.")


# ---------------------------------------------------------------------------
# 8. SAFE FILE MOVEMENT
# ---------------------------------------------------------------------------

def move_file_safely(source_file, destination_directory):

    destination = destination_directory / source_file.name

    if destination.exists():
        destination = (
            destination_directory /
            f"{source_file.stem}_{pd.Timestamp.now():%Y%m%d%H%M%S}"
            f"{source_file.suffix}"
        )

    shutil.move(str(source_file), str(destination))

    logger.info("File moved successfully: %s", destination.name)


# ---------------------------------------------------------------------------
# 9. FILE-LEVEL VALIDATION
# ---------------------------------------------------------------------------

def validate_file(file_path):

    file_size = file_path.stat().st_size

    if file_size < min_file_size:

        logger.warning(
            "%s rejected: file size %s bytes is below minimum %s bytes.",
            file_path.name,
            file_size,
            min_file_size
        )

        move_file_safely(file_path, rejected_dir)
        return False

    try:

        header = pd.read_csv(file_path, nrows=0)

        actual_columns = list(header.columns)

        missing_columns = [
            column for column in required_columns
            if column not in actual_columns
        ]

        if missing_columns:

            logger.warning(
                "%s rejected: missing required columns: %s",
                file_path.name,
                ", ".join(missing_columns)
            )

            move_file_safely(file_path, rejected_dir)
            return False

    except Exception as error:

        logger.warning(
            "%s rejected: header validation failed: %s",
            file_path.name,
            error
        )

        move_file_safely(file_path, rejected_dir)
        return False

    logger.info("File validation passed: %s", file_path.name)

    return True


# ---------------------------------------------------------------------------
# 10. DATA CLEANSING AND TRANSFORMATION
# ---------------------------------------------------------------------------

def clean_data(data):

    text_columns = [
        "order_id",
        "drug_code",
        "hcp_name",
        "territory",
        "order_status"
    ]

    for column in text_columns:

        data[column] = (
            data[column]
            .astype("string")
            .str.strip()
            .str.upper()
        )

    # Replace missing or empty rebates with zero.
    data["rebate_pct"] = (
        data["rebate_pct"]
        .replace(r"^\s*$", pd.NA, regex=True)
        .fillna("0")
    )

    # Convert numeric columns.
    data["vials_qty"] = pd.to_numeric(
        data["vials_qty"],
        errors="raise"
    ).astype("int64")

    data["unit_price_usd"] = pd.to_numeric(
        data["unit_price_usd"],
        errors="raise"
    ).astype("float64")

    data["rebate_pct"] = pd.to_numeric(
        data["rebate_pct"],
        errors="raise"
    ).astype("float64")

    # Parse both YYYY-MM-DD and DD/MM/YYYY formats.
    data["order_date"] = pd.to_datetime(
        data["order_date"],
        format="mixed",
        dayfirst=True,
        errors="raise"
    ).dt.date

    return data


# ---------------------------------------------------------------------------
# 11. REMOVE DUPLICATE ORDERS
# ---------------------------------------------------------------------------

def remove_duplicates(data):

    duplicate_count = int(
        data.duplicated(subset=["order_id"], keep="last").sum()
    )

    data = data.drop_duplicates(
        subset=["order_id"],
        keep="last"
    ).copy()

    logger.info("Duplicate rows dropped: %s", duplicate_count)

    return data, duplicate_count


# ---------------------------------------------------------------------------
# 12. APPLY BUSINESS RULES AND QUARANTINE INVALID RECORDS
# ---------------------------------------------------------------------------

def quarantine_invalid_records(data):

    quantity_invalid = data["vials_qty"] <= 0

    rebate_invalid = (
        (data["rebate_pct"] < 0) |
        (data["rebate_pct"] > max_rebate)
    )

    invalid_mask = quantity_invalid | rebate_invalid

    quarantine_data = data.loc[invalid_mask].copy()

    valid_data = data.loc[~invalid_mask].copy()

    # Assign human-readable rejection reasons.
    reasons = []

    for index in quarantine_data.index:

        row_reasons = []

        if quantity_invalid.loc[index]:
            row_reasons.append("INVALID_QTY")

        if rebate_invalid.loc[index]:
            row_reasons.append("REBATE_OUT_OF_RANGE")

        reasons.append("; ".join(row_reasons))

    quarantine_data["rejection_reason"] = reasons

    quarantine_data.to_csv(
        quarantine_csv,
        index=False
    )

    logger.info(
        "Quarantined rows extracted: %s",
        len(quarantine_data)
    )

    return valid_data, quarantine_data


# ---------------------------------------------------------------------------
# 13. REMOVE CANCELLED ORDERS
# ---------------------------------------------------------------------------

def filter_cancelled_orders(data):

    cancelled_mask = data["order_status"] == "CANCELLED"

    cancelled_count = int(cancelled_mask.sum())

    data = data.loc[~cancelled_mask].copy()

    logger.info("Cancelled rows filtered: %s", cancelled_count)

    return data, cancelled_count


# ---------------------------------------------------------------------------
# 14. CALCULATE COMMERCIAL REVENUE METRICS
# ---------------------------------------------------------------------------

def calculate_revenue(data):

    data["gross_amount_usd"] = (
        data["vials_qty"] * data["unit_price_usd"]
    ).round(2)

    data["net_amount_usd"] = (
        data["gross_amount_usd"] *
        (1 - data["rebate_pct"] / 100)
    ).round(2)

    return data


# ---------------------------------------------------------------------------
# 15. LOAD CLEAN DATA INTO POSTGRESQL
# ---------------------------------------------------------------------------

def load_to_database(data):

    with engine.begin() as connection:

        connection.execute(
            text("TRUNCATE TABLE stg_clean_pharmacy_orders")
        )

        if not data.empty:

            data.to_sql(
                name="stg_clean_pharmacy_orders",
                con=connection,
                if_exists="append",
                index=False
            )

    logger.info(
        "Clean rows loaded into PostgreSQL: %s",
        len(data)
    )


# ---------------------------------------------------------------------------
# 16. MAIN PIPELINE EXECUTION
# ---------------------------------------------------------------------------

def main():

    logger.info("=" * 65)
    logger.info("STARTING TASK 7 VALIDATION AND TRANSFORMATION PIPELINE")
    logger.info("=" * 65)

    initialize_database()

    incoming_files = sorted(incoming_dir.glob("*.csv"))

    if not incoming_files:

        logger.warning("No CSV files found in incoming directory.")
        return

    valid_files = []

    data_frames = []

    source_rows = 0

    # Validate files before reading complete records.
    for file_path in incoming_files:

        if validate_file(file_path):

            valid_files.append(file_path)

            file_data = pd.read_csv(file_path)

            source_rows += len(file_data)

            data_frames.append(file_data)

    if not data_frames:

        logger.warning("No valid CSV files available for processing.")
        return

    # Combine all validated source records.
    combined_data = pd.concat(
        data_frames,
        ignore_index=True
    )

    logger.info("Total incoming rows processed: %s", source_rows)

    # Perform data cleansing.
    cleaned_data = clean_data(combined_data)

    # Remove duplicate order identifiers.
    cleaned_data, duplicate_count = remove_duplicates(cleaned_data)

    # Apply row-level business validation.
    valid_data, quarantine_data = quarantine_invalid_records(
        cleaned_data
    )

    quarantined_count = len(quarantine_data)

    # Exclude cancelled records.
    valid_data, cancelled_count = filter_cancelled_orders(valid_data)

    # Calculate revenue.
    valid_data = calculate_revenue(valid_data)

    # Load valid records into PostgreSQL.
    load_to_database(valid_data)

    loaded_count = len(valid_data)

    # Calculate revenue totals.
    total_gross = valid_data["gross_amount_usd"].sum()

    total_net = valid_data["net_amount_usd"].sum()

    logger.info("Total gross revenue: $%.2f", total_gross)

    logger.info("Total net revenue: $%.2f", total_net)

    # Archive files only after successful database loading.
    for file_path in valid_files:

        move_file_safely(file_path, archive_dir)

    # Mathematical reconciliation.
    reconciliation_total = (
        loaded_count +
        quarantined_count +
        duplicate_count +
        cancelled_count
    )

    logger.info("-" * 65)
    logger.info("FINAL RECONCILIATION SUMMARY")
    logger.info("Total incoming rows: %s", source_rows)
    logger.info("Clean rows loaded: %s", loaded_count)
    logger.info("Quarantined rows: %s", quarantined_count)
    logger.info("Duplicate rows dropped: %s", duplicate_count)
    logger.info("Cancelled rows filtered: %s", cancelled_count)

    logger.info(
        "RECONCILIATION: %s = %s + %s + %s + %s",
        source_rows,
        loaded_count,
        quarantined_count,
        duplicate_count,
        cancelled_count
    )

    if source_rows == reconciliation_total:

        logger.info("RECONCILIATION STATUS: BALANCED")

    else:

        logger.error("RECONCILIATION STATUS: NOT BALANCED")

        raise ValueError("Row reconciliation failed.")

    logger.info("=" * 65)
    logger.info("TASK 7 PROCESSING COMPLETED SUCCESSFULLY")
    logger.info("=" * 65)


# ---------------------------------------------------------------------------
# 17. PROGRAM ENTRY POINT
# ---------------------------------------------------------------------------

if __name__ == "__main__":

    try:

        main()

    except Exception:

        logger.exception("Task 7 pipeline failed.")

        raise

    finally:

        engine.dispose()
