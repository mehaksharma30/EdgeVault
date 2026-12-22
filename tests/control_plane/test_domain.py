import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "services" / "control-plane"))
from app.domain import CertificateState, can_transition


def test_certificate_happy_path():
    assert can_transition(CertificateState.PENDING, CertificateState.VALIDATED)
    assert can_transition(CertificateState.VALIDATED, CertificateState.ACTIVE)
    assert can_transition(CertificateState.ACTIVE, CertificateState.ROTATION_PENDING)


def test_certificate_forbids_retired_revival():
    assert not can_transition(CertificateState.RETIRED, CertificateState.ACTIVE)
    assert not can_transition(CertificateState.PENDING, CertificateState.ACTIVE)
