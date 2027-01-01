"""Offline guards for the encrypted-data publishing design (no network, no secrets).

These caught real misses: workflows called ``pkbrokers/scripts/branch_sync.py`` (the file lives in
``scripts/``) so the publish step silently skipped, and the tick workflow copied *plaintext* .pkl
files into the public branch.
"""
import re
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
WORKFLOWS = sorted((ROOT / ".github" / "workflows").glob("*.yml"))


def _steps(path):
    wf = yaml.safe_load(path.read_text())
    return [(job, st) for job in wf["jobs"].values() for st in job.get("steps", [])]


@pytest.mark.parametrize("wf", WORKFLOWS, ids=lambda p: p.name)
def test_every_repo_script_called_by_a_workflow_exists(wf):
    """`python3 <path>.py` in any run step must point at a real file (a wrong path made w0 skip silently)."""
    missing = []
    for _, st in _steps(wf):
        for rel in re.findall(r"python3?\s+((?:pkbrokers/|scripts/)[\w/\.\-]+\.py)", st.get("run", "")):
            if not (ROOT / rel).exists():
                missing.append(rel)
    assert not missing, f"{wf.name} references scripts that do not exist: {sorted(set(missing))}"


def test_tick_workflow_never_publishes_plaintext_pkl():
    text = (ROOT / ".github/workflows/w0-workflow-ticks-update.yml").read_text()
    assert "merge-pkl" not in text, "plaintext .pkl must not be merged into the public branch"
    assert not re.search(r"pkscreener-data/actions-data-download/[^\"'\s]*\.pkl[\"'\s]", text)
    assert "validate_and_copy" not in text


def test_tick_workflow_steps_that_cd_away_from_env_dev_get_credentials():
    """.env.dev lives in the workspace root but these steps `cd pkbrokers/kite/examples` first."""
    wf = ROOT / ".github/workflows/w0-workflow-ticks-update.yml"
    by_name = {st.get("name"): st for _, st in _steps(wf)}
    for name in ("Run pkkite orchestrator from source", "Generate pkl files from ticks"):
        env = by_name[name].get("env", {})
        for key in ("TDU", "TAT", "PK_BACKUP_KEY", "PK_DB_PROVIDER", "CI_PAT"):
            assert key in env, f"{name!r} lacks {key}"


def test_history_offset_step_understands_encrypted_file_names():
    text = (ROOT / ".github/workflows/w1-workflow-history-data-child.yml").read_text()
    assert "stock_data_base_" in text and ".pkl.enc" in text
    assert "stock_data_17122025.pkl" not in text   # dead hard-coded plaintext URL


def test_data_manager_prefers_encrypted_artifacts_and_skips_plain_urls():
    from pkbrokers.kite.datamanager import InstrumentDataManager as DataManager

    dm = object.__new__(DataManager)
    dm.logger = MagicMock()
    mgr = MagicMock()

    def fake_download(file_type="daily", validate_freshness=False):
        import tempfile, os
        fd, path = tempfile.mkstemp(suffix=".pkl")
        os.write(fd, b"decrypted-pickle-bytes"); os.close(fd)
        return True, path, 0
    mgr._download_encrypted_from_github.side_effect = fake_download
    with patch("pkbrokers.bot.dataSharingManager.DataSharingManager", return_value=mgr), \
         patch("pkbrokers.kite.datamanager.requests.head") as head:
        assert dm._check_pickle_exists_remote() is True
        assert dm._fetch_encrypted_daily_bytes() == b"decrypted-pickle-bytes"   # cached, not re-downloaded
    head.assert_not_called()
    assert mgr._download_encrypted_from_github.call_count == 1


def test_data_manager_falls_back_to_plain_url_when_nothing_encrypted():
    from pkbrokers.kite.datamanager import InstrumentDataManager as DataManager

    dm = object.__new__(DataManager)
    dm.logger = MagicMock()
    dm.raw_pickle_url = "https://example.invalid/stock_data.pkl"
    dm.fallback_pickle_url = dm.daily_candles_url = "https://example.invalid/none.pkl"
    mgr = MagicMock()
    mgr._download_encrypted_from_github.return_value = (False, None, 0)
    with patch("pkbrokers.bot.dataSharingManager.DataSharingManager", return_value=mgr), \
         patch("pkbrokers.kite.datamanager.requests.head") as head:
        head.return_value = MagicMock(status_code=200)
        assert dm._check_pickle_exists_remote() is True
        assert getattr(dm, "_using_encrypted", None) is False
        head.assert_called()
