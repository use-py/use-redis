import importlib.metadata

import use_redis


def test_version_matches_installed_metadata():
    assert use_redis.__version__ == importlib.metadata.version("use-redis")
