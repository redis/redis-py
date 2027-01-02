from math import inf, isnan

import redis

from redis.commands.bf import _parse_to_legacy_float_list, _parse_topk_info_legacy
from redis.commands.bf.commands import TDIGEST_QUANTILE, TOPK_INFO


def test_legacy_float_list_matches_resp2_shapes():
    assert _parse_to_legacy_float_list([3.0, 5.0]) == [3, 5]
    assert _parse_to_legacy_float_list([0.5, 0.9]) == [0.5, 0.9]

    nan_result = _parse_to_legacy_float_list([float("nan")])
    assert len(nan_result) == 1 and nan_result[0] == "nan"

    result = _parse_to_legacy_float_list([1.0, 3.0, inf, -inf])
    assert result[:2] == [1, 3]
    assert result[2] == inf and result[3] == -inf
    assert not isnan(result[2])


def test_default_client_uses_legacy_module_callbacks():
    client = redis.Redis(legacy_responses=True)
    client.tdigest()
    client.topk()
    assert client.response_callbacks[TDIGEST_QUANTILE.upper()] is _parse_to_legacy_float_list
    assert client.response_callbacks[TOPK_INFO.upper()] is _parse_topk_info_legacy


def test_legacy_topk_info_decay_is_a_string():
    info = _parse_topk_info_legacy(
        {"k": 3, "width": 50, "depth": 4, "decay": 0.9}
    )
    assert info.decay == "0.9"
    assert isinstance(info.decay, str)
