"""Tests for gedi_download callback payload and granule_names filter.

Covers three recent fixes in daac.py:
  1. on_granule_complete ginfo now includes a 'path' key.
  2. gedi_download accepts a granule_names filter forwarded to CMR
     (with .h5 stripped).
  3. GEDIAccessor.search_data DOI fallback warning names both dropped
     filters (short_name and version).

No network required — earthaccess and download_granule are patched.
"""

import logging
import os
from unittest.mock import MagicMock

import pytest


FAKE_FNAME = "GEDI02_A_2020123120000_O12345_01_T00001_02_003_01_V002.h5"
# Derived from FAKE_FNAME: year=2020, doy=123


def _make_granule(fname=FAKE_FNAME):
    g = MagicMock()
    g.data_links.return_value = [f"s3://test-bucket/{fname}"]
    return g


@pytest.fixture
def patch_daac(monkeypatch):
    """Patch GEDIAccessor, get_dask_client, gedi_vars_expand, pqdm, download_granule.

    Yields (daac_module, accessor_mock, calls) where `calls` is a dict that
    pqdm's side_effect will populate with the download_func partial used.
    """
    from gedih3 import daac

    # Force pqdm path, not dask
    monkeypatch.setattr(daac, "get_dask_client", lambda: None)

    # Skip product-variable expansion — the test passes explicit lists
    monkeypatch.setattr(daac, "gedi_vars_expand", lambda pv, version=None: pv)

    # Fake accessor — authenticate() never runs, search_data returns granules
    accessor = MagicMock()
    monkeypatch.setattr(daac, "GEDIAccessor", MagicMock(return_value=accessor))

    state = {"download_calls": [], "pqdm_results": None}

    def fake_pqdm(items, download_func, n_jobs):
        # Invoke the partial — this exercises download_granule's signature path
        return [download_func(i) for i in items]

    monkeypatch.setattr(daac, "pqdm", fake_pqdm)

    yield daac, accessor, state


def test_callback_path_on_pending_and_downloaded(patch_daac, tmp_path, monkeypatch):
    """PENDING gets the target path; DOWNLOADED gets the real downloaded path."""
    daac, accessor, _ = patch_daac
    odir = str(tmp_path / "soc")
    expected_target = os.path.join(odir, "2020", "123", FAKE_FNAME)

    accessor.search_data.return_value = [_make_granule()]

    # download_granule returns the real path on success
    monkeypatch.setattr(daac, "download_granule",
                        lambda granule, **kw: expected_target)

    events = []

    def cb(ginfo, status):
        events.append((status, dict(ginfo)))

    daac.gedi_download(
        product_vars={"L2A": ["shot_number"]},
        odir=odir,
        on_granule_complete=cb,
    )

    # Exactly one PENDING and one DOWNLOADED event
    statuses = [s for s, _ in events]
    assert statuses == ["PENDING", "DOWNLOADED"], statuses

    pending = events[0][1]
    downloaded = events[1][1]

    # All four keys present on both
    for g in (pending, downloaded):
        assert set(g.keys()) >= {"orbit", "granule", "track", "path"}
        assert g["orbit"] == 12345
        assert g["granule"] == 1
        assert g["track"] == 1

    assert pending["path"] == expected_target
    assert downloaded["path"] == expected_target


def test_callback_path_on_failed(patch_daac, tmp_path, monkeypatch):
    """FAILED status still fires the callback and reports path=None."""
    daac, accessor, _ = patch_daac
    odir = str(tmp_path / "soc")

    accessor.search_data.return_value = [_make_granule()]
    monkeypatch.setattr(daac, "download_granule", lambda granule, **kw: None)

    events = []
    daac.gedi_download(
        product_vars={"L2A": ["shot_number"]},
        odir=odir,
        on_granule_complete=lambda g, s: events.append((s, dict(g))),
    )

    statuses = [s for s, _ in events]
    assert statuses == ["PENDING", "FAILED"]
    failed = events[1][1]
    assert failed["path"] is None
    # PENDING still carries the target path even though the download failed
    assert events[0][1]["path"].endswith(FAKE_FNAME)


def test_granule_names_forwarded_with_h5_suffix_stripped(patch_daac, tmp_path, monkeypatch):
    """granule_names reaches search_data as granule_name=[stems] (no .h5)."""
    daac, accessor, _ = patch_daac
    odir = str(tmp_path / "soc")

    accessor.search_data.return_value = []  # no downloads, just checking forwarding
    monkeypatch.setattr(daac, "download_granule", lambda granule, **kw: None)

    names = [
        FAKE_FNAME,                              # with .h5
        FAKE_FNAME.replace(".h5", ""),           # already a stem
        "GEDI04_A_2021001000000_O00001_01_T00001_02_003_02_V002.h5",
    ]

    daac.gedi_download(
        product_vars={"L2A": ["shot_number"]},
        odir=odir,
        granule_names=names,
    )

    accessor.search_data.assert_called_once()
    _, kwargs = accessor.search_data.call_args
    assert "granule_name" in kwargs
    forwarded = kwargs["granule_name"]
    assert all(not n.endswith(".h5") for n in forwarded), forwarded
    assert forwarded[0] == FAKE_FNAME[:-3]
    assert forwarded[1] == FAKE_FNAME[:-3]  # already a stem, unchanged
    assert len(forwarded) == 3


def test_granule_names_none_does_not_forward(patch_daac, tmp_path, monkeypatch):
    """Default (None) must NOT add granule_name to the search call."""
    daac, accessor, _ = patch_daac
    odir = str(tmp_path / "soc")
    accessor.search_data.return_value = []
    monkeypatch.setattr(daac, "download_granule", lambda granule, **kw: None)

    daac.gedi_download(
        product_vars={"L2A": ["shot_number"]},
        odir=odir,
    )

    _, kwargs = accessor.search_data.call_args
    assert "granule_name" not in kwargs


def test_doi_fallback_warning_mentions_dropped_version(monkeypatch):
    """DOI fallback log must name 'version' as a dropped filter.

    gedih3.daac's logger has propagate=False, so caplog (root-based) can't
    observe it. Attach a list handler directly to the module logger.
    """
    from gedih3 import daac

    call_count = {"n": 0}

    def fake_search(**kwargs):
        call_count["n"] += 1
        if call_count["n"] == 1:
            return []
        return [object(), object()]

    monkeypatch.setattr(daac.earthaccess, "search_data", fake_search)
    # search_data now reconciles len(granules) vs CMR-Hits; stub the count seam
    # so the offline fallback path doesn't hit the network. 0 keeps both the
    # empty first result and the 2-object fallback result "complete".
    monkeypatch.setattr(daac, "_cmr_hits", lambda search_params: 0)

    captured = []

    class ListHandler(logging.Handler):
        def emit(self, record):
            captured.append(record)

    handler = ListHandler(level=logging.WARNING)
    daac.logger.addHandler(handler)
    try:
        acc = daac.GEDIAccessor.__new__(daac.GEDIAccessor)
        acc.product_files = {}
        acc.search_data("L2A", version=2)
    finally:
        daac.logger.removeHandler(handler)

    fallback_logs = [r for r in captured if "retrying with DOI" in r.getMessage()]
    assert fallback_logs, f"expected a DOI-fallback warning, got {[r.getMessage() for r in captured]}"
    msg = fallback_logs[0].getMessage()
    assert "version" in msg, msg
    assert "short_name" in msg, msg
    assert call_count["n"] == 2  # confirm fallback actually fired


def test_search_data_raises_on_silent_truncation(monkeypatch):
    """A CMR result shorter than CMR-Hits must raise after retries, not pass silently.

    Reproduces the 2026-06-24 incident class: earthaccess returns fewer granules
    than the authoritative CMR-Hits count with no exception. search_data must
    reconcile and fail loud rather than treat the partial list as complete.
    """
    from gedih3 import daac
    from gedih3.exceptions import GediIncompleteListingError

    # CMR claims 100; both earthaccess AND the direct CMR-walk fallback only ever
    # return 80 -> persistent shortfall through both backends.
    monkeypatch.setattr(daac, "_cmr_hits", lambda search_params: 100)
    monkeypatch.setattr(daac.earthaccess, "search_data",
                        lambda **kwargs: [object()] * 80)
    monkeypatch.setattr(daac, "_paginated_granules",
                        lambda search_params: [object()] * 80)
    monkeypatch.setattr(daac.time, "sleep", lambda *_: None)  # no backoff wait

    acc = daac.GEDIAccessor.__new__(daac.GEDIAccessor)
    acc.product_files = {}
    with pytest.raises(GediIncompleteListingError) as exc:
        acc.search_data("L2A", version=2)
    assert exc.value.expected == 100
    assert exc.value.received == 80


def test_search_data_falls_back_to_cmr_walk(monkeypatch):
    """When earthaccess truncates, the direct CMR walk fallback cures it.

    earthaccess returns a partial list (its known short-page bug); the direct
    CMR-Search-After walk returns the full count, so search_data returns the
    complete listing without raising.
    """
    from gedih3 import daac

    monkeypatch.setattr(daac, "_cmr_hits", lambda search_params: 100)
    # Primary backend truncates (earthaccess get_results short-page bug)...
    monkeypatch.setattr(daac.earthaccess, "search_data",
                        lambda **kwargs: [object()] * 80)
    # ...fallback walk returns the complete listing.
    monkeypatch.setattr(daac, "_paginated_granules",
                        lambda search_params: [object()] * 100)

    acc = daac.GEDIAccessor.__new__(daac.GEDIAccessor)
    acc.product_files = {}
    granules = acc.search_data("L2A", version=2)
    assert len(granules) == 100


def test_search_data_fallback_tolerates_umm_json_skew(monkeypatch):
    """A sub-percent fallback shortfall is endpoint skew, not truncation.

    The umm_json cursor walk renders <= CMR-Hits whenever a granule's UMM-G doc
    isn't rendered (observed L1B: 96,873 walked vs 96,888 Hits — 15 anomalous
    old records). With cursor exhaustion as the completeness signal, the tolerant
    fallback gate accepts it instead of failing an otherwise-complete listing.
    """
    from gedih3 import daac

    monkeypatch.setattr(daac, "_cmr_hits", lambda search_params: 96888)
    # earthaccess truncates on its short-page bug -> triggers the fallback...
    monkeypatch.setattr(daac.earthaccess, "search_data",
                        lambda **kwargs: [object()] * 75985)
    # ...direct walk reaches cursor exhaustion 15 short of Hits (0.015% skew).
    monkeypatch.setattr(daac, "_paginated_granules",
                        lambda search_params: [object()] * 96873)
    monkeypatch.setattr(daac.time, "sleep", lambda *_: None)

    acc = daac.GEDIAccessor.__new__(daac.GEDIAccessor)
    acc.product_files = {}
    granules = acc.search_data("L2A", version=2)
    assert len(granules) == 96873  # accepted within tolerance, no raise


def test_search_data_fast_path_stays_strict(monkeypatch):
    """The fast path keeps the exact gate; a sub-tolerance earthaccess result
    still triggers the fallback (its only job is truncation detection)."""
    from gedih3 import daac

    walk_calls = {"n": 0}

    def fake_walk(search_params):
        walk_calls["n"] += 1
        return [object()] * 1000

    monkeypatch.setattr(daac, "_cmr_hits", lambda search_params: 1000)
    # 996/1000 is within the 0.5% fallback tolerance, but the fast path is strict.
    monkeypatch.setattr(daac.earthaccess, "search_data",
                        lambda **kwargs: [object()] * 996)
    monkeypatch.setattr(daac, "_paginated_granules", fake_walk)
    monkeypatch.setattr(daac.time, "sleep", lambda *_: None)

    acc = daac.GEDIAccessor.__new__(daac.GEDIAccessor)
    acc.product_files = {}
    granules = acc.search_data("L2A", version=2)
    assert walk_calls["n"] == 1     # fallback fired despite 996 being within tolerance
    assert len(granules) == 1000


def test_search_data_complete_listing_passes(monkeypatch):
    """When len(granules) >= CMR-Hits the search returns normally (no false positive)."""
    from gedih3 import daac

    monkeypatch.setattr(daac, "_cmr_hits", lambda search_params: 50)
    monkeypatch.setattr(daac.earthaccess, "search_data",
                        lambda **kwargs: [object()] * 50)

    acc = daac.GEDIAccessor.__new__(daac.GEDIAccessor)
    acc.product_files = {}
    granules = acc.search_data("L2A", version=2)
    assert len(granules) == 50


# ---------------------------------------------------------------------------
# earthaccess 1.0 compatibility. These drive the real CMR query objects with
# only the HTTP layer faked, so a renamed/removed earthaccess query class fails
# here instead of hiding behind a monkeypatched _cmr_hits/_paginated_granules.
# ---------------------------------------------------------------------------

_SEARCH_PARAMS = {"short_name": "GEDI02_A", "version": "002"}


class _FakeCMRResponse:
    def __init__(self, headers=None, items=None):
        self.headers = headers or {}
        self._items = items or []

    def raise_for_status(self):
        pass

    def json(self):
        return {"items": self._items}


def _cmr_item(i):
    url = f"https://data.lpdaac.earthdatacloud.nasa.gov/lp-prod-protected/GEDI02_A.002/g{i}/g{i}.h5"
    return {
        "meta": {"concept-id": f"G{i}-LPCLOUD", "provider-id": "LPCLOUD"},
        "umm": {"RelatedUrls": [{"URL": url, "Type": "GET DATA"}]},
    }


@pytest.fixture
def unauthenticated_cmr(monkeypatch):
    """Anonymous earthaccess auth, so the query uses a plain requests.Session."""
    from types import SimpleNamespace

    from gedih3 import daac

    monkeypatch.setattr(daac.earthaccess, "__auth__", SimpleNamespace(authenticated=False), raising=False)
    return daac


def test_cmr_hits_builds_a_real_query(unauthenticated_cmr, monkeypatch):
    """earthaccess 1.0 renamed DataGranules to DataGranulesQuery; _cmr_hits must
    work on both (it raised AttributeError on 1.0, failing every search)."""
    import requests

    daac = unauthenticated_cmr
    seen = {}

    def fake_get(self, url, headers=None, params=None, **kwargs):
        seen["url"], seen["params"] = url, params
        return _FakeCMRResponse(headers={"CMR-Hits": "42"})

    monkeypatch.setattr(requests.Session, "get", fake_get)
    assert daac._cmr_hits(_SEARCH_PARAMS) == 42
    assert "short_name=GEDI02_A" in seen["url"]
    assert seen["params"] == {"page_size": 0}


def test_paginated_granules_walks_cursor_with_real_query(unauthenticated_cmr, monkeypatch):
    """The direct CMR walk follows the search-after cursor and returns real
    DataGranule objects, on every supported earthaccess version."""
    import requests

    daac = unauthenticated_cmr
    pages = [
        _FakeCMRResponse(headers={"cmr-search-after": "c1"}, items=[_cmr_item(0), _cmr_item(1)]),
        _FakeCMRResponse(headers={"cmr-search-after": "c2"}, items=[_cmr_item(2)]),  # short page: not the end
        _FakeCMRResponse(headers={}, items=[]),
    ]
    cursors = []

    def fake_get(self, url, headers=None, params=None, **kwargs):
        cursors.append((headers or {}).get("cmr-search-after"))
        return pages[len(cursors) - 1]

    monkeypatch.setattr(requests.Session, "get", fake_get)
    granules = daac._paginated_granules(_SEARCH_PARAMS)
    assert [g["meta"]["concept-id"] for g in granules] == ["G0-LPCLOUD", "G1-LPCLOUD", "G2-LPCLOUD"]
    assert all(g.data_links()[0].endswith(".h5") for g in granules)
    assert cursors == [None, "c1", "c2"]


class _ResultsWithHits(list):
    """Stands in for earthaccess>=1.0 GranuleResults, which carries CMR-Hits."""

    def __init__(self, items, hits):
        super().__init__(items)
        self.hits = hits


def test_search_uses_hits_carried_by_results(monkeypatch):
    """earthaccess>=1.0 results carry CMR-Hits from the same query, so a complete
    listing needs no second CMR request."""
    from gedih3 import daac

    def no_extra_request(search_params):
        raise AssertionError("_cmr_hits called although the results carry hits")

    monkeypatch.setattr(daac, "_cmr_hits", no_extra_request)
    monkeypatch.setattr(daac.earthaccess, "search_data",
                        lambda **kwargs: _ResultsWithHits([object()] * 50, hits=50))

    acc = daac.GEDIAccessor.__new__(daac.GEDIAccessor)
    acc.product_files = {}
    assert len(acc.search_data("L2A", version=2)) == 50


def test_search_with_carried_hits_still_detects_truncation(monkeypatch):
    """Carried hits keep the strict fast-path gate: a short listing still falls
    back to the direct CMR walk, and only the retry loop re-counts."""
    from gedih3 import daac

    count_calls = {"n": 0}

    def counted_hits(search_params):
        count_calls["n"] += 1
        return 100

    monkeypatch.setattr(daac, "_cmr_hits", counted_hits)
    monkeypatch.setattr(daac.earthaccess, "search_data",
                        lambda **kwargs: _ResultsWithHits([object()] * 80, hits=100))
    monkeypatch.setattr(daac, "_paginated_granules", lambda search_params: [object()] * 100)

    acc = daac.GEDIAccessor.__new__(daac.GEDIAccessor)
    acc.product_files = {}
    assert len(acc.search_data("L2A", version=2)) == 100
    assert count_calls["n"] == 1  # the fallback's re-count only; the fast path used the carried hits


@pytest.mark.parametrize("results", [_ResultsWithHits([object()] * 50, hits=None), [object()] * 50],
                         ids=["results-hits-None", "plain-list"])
def test_search_counts_when_results_carry_no_hits(monkeypatch, results):
    """Results without a CMR-Hits count (earthaccess<1.0 lists, or 1.0 results
    whose hits is unknown) fall back to one _cmr_hits request."""
    from gedih3 import daac

    count_calls = {"n": 0}

    def counted_hits(search_params):
        count_calls["n"] += 1
        return 50

    monkeypatch.setattr(daac, "_cmr_hits", counted_hits)
    monkeypatch.setattr(daac.earthaccess, "search_data", lambda **kwargs: results)

    acc = daac.GEDIAccessor.__new__(daac.GEDIAccessor)
    acc.product_files = {}
    assert len(acc.search_data("L2A", version=2)) == 50
    assert count_calls["n"] == 1
