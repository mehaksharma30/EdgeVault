"""Pure domain rules shared by API handlers and tests."""

from enum import StrEnum


class CertificateState(StrEnum):
    PENDING = "pending"
    VALIDATED = "validated"
    ACTIVE = "active"
    EXPIRING = "expiring"
    ROTATION_PENDING = "rotation_pending"
    ROTATING = "rotating"
    RETIRED = "retired"
    FAILED = "failed"


ALLOWED_CERT_TRANSITIONS = {
    CertificateState.PENDING: {CertificateState.VALIDATED, CertificateState.FAILED},
    CertificateState.VALIDATED: {CertificateState.ACTIVE, CertificateState.FAILED},
    CertificateState.ACTIVE: {CertificateState.EXPIRING, CertificateState.ROTATION_PENDING, CertificateState.RETIRED},
    CertificateState.EXPIRING: {CertificateState.ROTATION_PENDING, CertificateState.RETIRED},
    CertificateState.ROTATION_PENDING: {CertificateState.ROTATING, CertificateState.FAILED},
    CertificateState.ROTATING: {CertificateState.ACTIVE, CertificateState.FAILED},
    CertificateState.RETIRED: set(),
    CertificateState.FAILED: {CertificateState.PENDING},
}


def can_transition(current: CertificateState, desired: CertificateState) -> bool:
    return desired in ALLOWED_CERT_TRANSITIONS[current]
