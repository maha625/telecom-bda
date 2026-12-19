import re
from cdr_generator import CELLS, make_cdr, random_msisdn


def test_msisdn_format():
    for _ in range(1000):
        assert re.fullmatch(r"0[67]\d{8}", random_msisdn())


def test_cdr_fields_and_bounds():
    for _ in range(1000):
        cdr = make_cdr()
        assert re.fullmatch(r"0[67]\d{8}", cdr["caller_msisdn"])
        assert re.fullmatch(r"0[67]\d{8}", cdr["callee_msisdn"])
        assert 0 <= cdr["duration_sec"] <= 14400
        assert 0 <= cdr["data_mb"] <= 10000
        assert cdr["cell_id"] in CELLS
        assert cdr["call_type"] in ("VOICE", "DATA", "SMS")
        assert cdr["status"] in ( "SUCCESS","FAILED","DROPPED","TIMEOUT")
        if cdr["call_type"] == "SMS":
            assert cdr["duration_sec"] == 0
        if cdr["call_type"] != "DATA":
            assert cdr["data_mb"] == 0.0