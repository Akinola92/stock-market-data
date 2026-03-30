import os
import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession


# Ensure local tests can import the package from src/ without installation.
ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))


@pytest.fixture(scope="session")
def spark():
    session = None
    
    # Set environment variables to help Spark find correct Python executable
    # This bypasses Windows Python execution alias issues
    python_executable = sys.executable
    os.environ["PYSPARK_PYTHON"] = python_executable
    os.environ["SPARK_LOCAL_PYTHON"] = python_executable

    # Prefer Databricks Connect session when available.
    try:
        from databricks.connect import DatabricksSession

        session = DatabricksSession.builder.getOrCreate()
        session.conf.set("spark.sql.session.timeZone", "UTC")
    except Exception:
        # Fallback to local Spark for non-Databricks-Connect environments.
        try:
            session = (
                SparkSession.builder.master("local[1]")
                .appName("market-data-project-tests")
                .config("spark.ui.enabled", "false")
                .config("spark.sql.shuffle.partitions", "1")
                .config("spark.sql.session.timeZone", "UTC")
                .config("spark.pyspark.python", python_executable)
                .config("spark.pyspark.driver.python", python_executable)
                .config("spark.pyspark.task.profiles", "false")
                .getOrCreate()
            )
        except Exception as exc:
            pytest.skip(f"Spark session unavailable for tests: {exc}")

    yield session

    try:
        session.stop()
    except Exception:
        pass
