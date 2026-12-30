import os
from pathlib import Path
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine


@pytest.fixture
def postgres16_schema():
    dsn = os.getenv("TEST_POSTGRES_DSN")
    if not dsn:
        pytest.skip("Set TEST_POSTGRES_DSN to run PostgreSQL 16 integration tests")

    engine = create_engine(dsn)
    schema = f"test_telecom_{uuid4().hex}"
    connection = engine.connect()
    try:
        connection.exec_driver_sql(f'CREATE SCHEMA "{schema}"')
        connection.commit()
        connection.exec_driver_sql(f'SET search_path TO "{schema}"')
        version = connection.exec_driver_sql("SHOW server_version_num").scalar_one()
        if int(version) // 10000 != 16:
            pytest.skip(f"PostgreSQL 16 required; connected to server_version_num={version}")

        config = Config(str(Path(__file__).resolve().parents[2] / "alembic.ini"))
        config.attributes["connection"] = connection
        config.attributes["version_table_schema"] = schema
        command.upgrade(config, "e91b4c7a2d08")
        connection.commit()
        yield connection, config
    finally:
        if not connection.closed:
            connection.rollback()
            connection.exec_driver_sql(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
            connection.commit()
            connection.close()
        engine.dispose()
