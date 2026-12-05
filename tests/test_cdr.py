import re
import sys
sys.path.insert(0, "simulator")
from cdr_generator import make_cdr, random_msisdn


def test_msisdn_format():
    for _ in range(1000):
        assert re.fullmatch(r"0[67]\d{8}", random_msisdn())


def test_cdr_fields_and_bounds():
    for _ in range(1000):
        cdr = make_cdr()
        assert 0 <= cdr["duration_sec"] <= 14400
        assert 0 <= cdr["data_mb"] <= 10000
        assert cdr["call_type"] in ("VOICE", "DATA", "SMS")
        assert cdr["status"] in ("SUCCESS", "FAILED", "DROPPED")