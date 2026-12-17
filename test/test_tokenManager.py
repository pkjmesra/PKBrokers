import os
import pickle
import tempfile

from pkbrokers.kite.tokenManager import TokenManager


def test_token_validation_rejects_status_text_and_control_characters():
    status_text = (
        "✅ PKTickBot is online\n\n📊 Candle Store Status:\n"
        "• Registered instruments: 0\n"
    ) + ("x" * 90)

    assert TokenManager.is_valid_token(status_text) is False
    assert TokenManager.is_valid_token("x" * 89) is False
    assert TokenManager.is_valid_token("A" * 90) is True


def test_invalid_cached_status_text_is_not_read_as_token():
    with tempfile.TemporaryDirectory() as temp_dir:
        manager = TokenManager()
        manager.cache_file = os.path.join(temp_dir, "kite_token.cache")
        manager.lock_file = manager.cache_file + ".lock"

        with open(manager.cache_file, "wb") as cache:
            pickle.dump(
                {
                    "token": "✅ PKTickBot is online\n" + ("x" * 90),
                    "timestamp": 1,
                },
                cache,
            )

        assert manager._read_cache() is None
