"""Self-signed TLS certificate generation and SHA-256 fingerprint pinning."""

from __future__ import annotations

import datetime as dt
import hashlib
import ipaddress
import ssl
from pathlib import Path

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID


def normalize_fingerprint(fp: str) -> str:
    """Normalize a SHA-256 certificate fingerprint to lowercase hex without colons."""
    cleaned = fp.strip().lower()
    if cleaned.startswith("sha256:"):
        cleaned = cleaned[len("sha256:") :]
    cleaned = cleaned.replace(":", "").replace(" ", "")
    if len(cleaned) != 64:
        raise ValueError(f"Invalid SHA-256 fingerprint (expected 64 hex chars): {fp!r}")
    int(cleaned, 16)  # validate hex
    return cleaned


def format_fingerprint(hex_digest: str) -> str:
    """Format a 64-char hex digest as 'sha256:AA:BB:...'."""
    norm = normalize_fingerprint(hex_digest).upper()
    pairs = ":".join(norm[i : i + 2] for i in range(0, 64, 2))
    return f"sha256:{pairs}"


def cert_der_fingerprint(der_bytes: bytes) -> str:
    """Return normalized 64-char lowercase hex SHA-256 fingerprint of DER cert."""
    return hashlib.sha256(der_bytes).hexdigest()


def cert_file_fingerprint(cert_path: Path) -> str:
    """Return formatted 'sha256:AA:BB:...' fingerprint of a PEM certificate file."""
    cert = x509.load_pem_x509_certificate(cert_path.read_bytes())
    der = cert.public_bytes(serialization.Encoding.DER)
    return format_fingerprint(cert_der_fingerprint(der))


def generate_self_signed_cert(
    cert_path: Path,
    key_path: Path,
    *,
    hosts: list[str] | None = None,
    valid_days: int = 825,
) -> str:
    """Generate a self-signed TLS certificate + private key and return its SHA-256 fingerprint."""
    hosts = hosts or ["127.0.0.1", "localhost"]
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)

    cn = hosts[0]
    subject = issuer = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, cn)])

    san_entries: list[x509.GeneralName] = []
    for h in hosts:
        h = h.strip()
        if not h:
            continue
        try:
            san_entries.append(x509.IPAddress(ipaddress.ip_address(h)))
        except ValueError:
            san_entries.append(x509.DNSName(h))

    now = dt.datetime.now(dt.timezone.utc)
    builder = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(issuer)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - dt.timedelta(minutes=5))
        .not_valid_after(now + dt.timedelta(days=valid_days))
        .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
    )
    if san_entries:
        builder = builder.add_extension(x509.SubjectAlternativeName(san_entries), critical=False)

    cert = builder.sign(key, hashes.SHA256())

    cert_path.parent.mkdir(parents=True, exist_ok=True)
    key_path.parent.mkdir(parents=True, exist_ok=True)
    cert_path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    key_path.write_bytes(
        key.private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.TraditionalOpenSSL,
            encryption_algorithm=serialization.NoEncryption(),
        )
    )
    try:
        key_path.chmod(0o600)
    except OSError:
        pass

    der = cert.public_bytes(serialization.Encoding.DER)
    return format_fingerprint(cert_der_fingerprint(der))


def make_pinned_ssl_context() -> ssl.SSLContext:
    """Create an SSLContext that performs TLS without CA verification (fingerprint checked separately)."""
    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    return ctx
