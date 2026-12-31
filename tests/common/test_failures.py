from __future__ import annotations

import pytest

from pipelines.common.failures import FailureRateExceeded, check_failure_rate


def test_failure_rate_threshold():
    check_failure_rate(failed=10, total=100)
    with pytest.raises(FailureRateExceeded):
        check_failure_rate(failed=11, total=100)
    check_failure_rate(failed=0, total=0)
