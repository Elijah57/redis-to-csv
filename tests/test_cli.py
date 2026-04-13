import pytest


def test_import():
    from redis_csv_exporter import main

    assert main is not None


def test_version():
    from redis_csv_exporter import __version__

    assert __version__ == "1.0.0"
