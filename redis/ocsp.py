import base64
import datetime
import hashlib
import ssl
from urllib.parse import quote, urlparse

import cryptography.hazmat.primitives.hashes
import requests
from cryptography import hazmat, x509
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat import backends
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.dsa import DSAPublicKey
from cryptography.hazmat.primitives.asymmetric.ec import ECDSA, EllipticCurvePublicKey
from cryptography.hazmat.primitives.asymmetric.padding import PKCS1v15
from cryptography.hazmat.primitives.asymmetric.rsa import RSAPublicKey
from cryptography.x509 import ocsp

from redis.exceptions import AuthorizationError, ConnectionError


def _verify_response(issuer_cert, ocsp_response):
    pubkey = issuer_cert.public_key()
    try:
        if isinstance(pubkey, RSAPublicKey):
            pubkey.verify(
                ocsp_response.signature,
                ocsp_response.tbs_response_bytes,
                PKCS1v15(),
                ocsp_response.signature_hash_algorithm,
            )
        elif isinstance(pubkey, DSAPublicKey):
            pubkey.verify(
                ocsp_response.signature,
                ocsp_response.tbs_response_bytes,
                ocsp_response.signature_hash_algorithm,
            )
        elif isinstance(pubkey, EllipticCurvePublicKey):
            pubkey.verify(
                ocsp_response.signature,
                ocsp_response.tbs_response_bytes,
                ECDSA(ocsp_response.signature_hash_algorithm),
            )
        else:
            pubkey.verify(ocsp_response.signature, ocsp_response.tbs_response_bytes)
    except InvalidSignature:
        raise ConnectionError("failed to valid ocsp response")


def _utc_time(obj, name):
    """Read the timezone-aware ``<name>_utc`` property, falling back to the naive
    UTC ``<name>`` on cryptography releases that predate it. The naive properties
    are deprecated and warn on every access where the aware ones exist."""
    try:
        return getattr(obj, f"{name}_utc")
    except AttributeError:
        value = getattr(obj, name)
        return value and value.replace(tzinfo=datetime.timezone.utc)


def _check_certificate(issuer_cert, cert, ocsp_bytes, validate=True):
    """A wrapper the return the validity of a known ocsp certificate"""

    ocsp_response = ocsp.load_der_ocsp_response(ocsp_bytes)

    if ocsp_response.response_status == ocsp.OCSPResponseStatus.UNAUTHORIZED:
        raise AuthorizationError("you are not authorized to view this ocsp certificate")
    if ocsp_response.response_status == ocsp.OCSPResponseStatus.SUCCESSFUL:
        # Bind the response to the certificate we are validating. A response is
        # only about the serial it names, so a validly signed GOOD response for
        # a different (non-revoked) certificate from the same issuer must not be
        # accepted in place of the one under check.
        if ocsp_response.serial_number != cert.serial_number:
            raise ConnectionError(
                "ocsp response serial number does not match the certificate"
            )
        if ocsp_response.certificate_status != ocsp.OCSPCertStatus.GOOD:
            raise ConnectionError(
                f"Received an {str(ocsp_response.certificate_status).split('.')[1]} "
                "ocsp certificate status"
            )
    else:
        raise ConnectionError(
            "failed to retrieve a successful response from the ocsp responder"
        )

    # this_update / next_update are timezone-aware UTC, so compare against an
    # aware UTC now rather than datetime.now(), which is local time. Comparing a
    # UTC timestamp to local time let a stale response (next_update already in
    # the past) pass the freshness check by the host's offset west of UTC.
    now = datetime.datetime.now(datetime.timezone.utc)
    if _utc_time(ocsp_response, "this_update") >= now:
        raise ConnectionError("ocsp certificate was issued in the future")

    next_update = _utc_time(ocsp_response, "next_update")
    if next_update and next_update < now:
        raise ConnectionError("ocsp certificate has invalid update - in the past")

    responder_name = ocsp_response.responder_name
    responder_hash = ocsp_response.responder_key_hash

    cert_to_validate = issuer_cert
    # Per RFC 6960 §4.2.1, ResponderID.byKey is always the SHA-1 hash of the
    # responder's public key, regardless of the CertID hash algorithm (which
    # OCSPVerifier sets to SHA-256). Compare against the issuer certificate's
    # SHA-1 key hash rather than ocsp_response.issuer_key_hash.
    if (
        responder_name is not None
        and responder_name == issuer_cert.subject
        or responder_hash is not None
        and responder_hash == _get_pubkey_hash(issuer_cert)
    ):
        cert_to_validate = issuer_cert
    else:
        certs = ocsp_response.certificates
        responder_certs = _get_certificates(
            certs, issuer_cert, responder_name, responder_hash
        )

        try:
            responder_cert = responder_certs[0]
        except IndexError:
            raise ConnectionError("no certificates found for the responder")

        try:
            ext = responder_cert.extensions.get_extension_for_class(
                x509.ExtendedKeyUsage
            )
        except x509.ExtensionNotFound:
            raise ConnectionError("delegate not authorized for ocsp signing")
        if x509.oid.ExtendedKeyUsageOID.OCSP_SIGNING not in ext.value:
            raise ConnectionError("delegate not authorized for ocsp signing")
        # A delegate normally carries id-pkix-ocsp-nocheck, so it is never
        # checked for revocation and its validity period is all that bounds
        # how long its key is trusted.
        if not (
            _utc_time(responder_cert, "not_valid_before")
            <= now
            <= _utc_time(responder_cert, "not_valid_after")
        ):
            raise ConnectionError("delegate certificate is outside its validity period")
        cert_to_validate = responder_cert

    if validate:
        # The issuer and any delegated responder certificate come from the
        # peer's chain, the AIA fetch or the response itself, none of which is
        # authenticated. Without these checks anyone can mint a key pair with
        # the issuer's name and sign a GOOD response for a revoked certificate.
        try:
            cert.verify_directly_issued_by(issuer_cert)
            if cert_to_validate is not issuer_cert:
                cert_to_validate.verify_directly_issued_by(issuer_cert)
        except (ValueError, TypeError, InvalidSignature):
            raise ConnectionError(
                f"certificate was not issued by {issuer_cert.subject.rfc4514_string()}"
            )
        _verify_response(cert_to_validate, ocsp_response)
    return True


def _get_certificates(certs, issuer_cert, responder_name, responder_hash):
    if responder_name is None:
        certificates = [
            c
            for c in certs
            if _get_pubkey_hash(c) == responder_hash and c.issuer == issuer_cert.subject
        ]
    else:
        certificates = [
            c
            for c in certs
            if c.subject == responder_name and c.issuer == issuer_cert.subject
        ]

    return certificates


def _read_der_tlv(data, offset):
    tag = data[offset]
    pos = offset + 1
    first = data[pos]
    pos += 1
    if first < 0x80:
        length = first
    else:
        num_bytes = first & 0x7F
        length = int.from_bytes(data[pos : pos + num_bytes], "big")
        pos += num_bytes
    end = pos + length
    return tag, data[pos:end], end


def _get_pubkey_hash(certificate):
    # Compute the RFC 5280 §4.2.1.2 / RFC 6960 §4.2.1 SHA-1 hash of the
    # subjectPublicKey BIT STRING from SubjectPublicKeyInfo DER, passing
    # usedforsecurity=False so identifier matching works under FIPS builds
    # (cryptography's SubjectKeyIdentifier.from_public_key uses security-default
    # hashlib.sha1 on supported older releases such as 41.0.7).
    spki = certificate.public_key().public_bytes(
        serialization.Encoding.DER,
        serialization.PublicFormat.SubjectPublicKeyInfo,
    )
    seq_tag, seq_body, _ = _read_der_tlv(spki, 0)
    alg_tag, _, next_pos = _read_der_tlv(seq_body, 0)
    bit_tag, bit_body, _ = _read_der_tlv(seq_body, next_pos)
    if (
        seq_tag != 0x30
        or alg_tag != 0x30
        or bit_tag != 0x03
        or not bit_body
        or bit_body[0] != 0
    ):
        raise ValueError("invalid SubjectPublicKeyInfo DER")
    return hashlib.sha1(bit_body[1:], usedforsecurity=False).digest()


def ocsp_staple_verifier(con, ocsp_bytes, expected=None):
    """An implementation of a function for set_ocsp_client_callback in PyOpenSSL.

    This function validates that the provide ocsp_bytes response is valid,
    and matches the expected, stapled responses.
    """
    if ocsp_bytes in [b"", None]:
        raise ConnectionError("no ocsp response present")

    issuer_cert = None
    peer_cert = con.get_peer_certificate().to_cryptography()
    for c in con.get_peer_cert_chain():
        cert = c.to_cryptography()
        if cert.subject == peer_cert.issuer:
            issuer_cert = cert
            break

    if issuer_cert is None:
        raise ConnectionError("no matching issuer cert found in certificate chain")

    if expected is not None:
        e = x509.load_pem_x509_certificate(expected)
        if peer_cert != e:
            raise ConnectionError("received and expected certificates do not match")

    return _check_certificate(issuer_cert, peer_cert, ocsp_bytes)


class OCSPVerifier:
    """A class to verify ssl sockets for RFC6960/RFC6961. This can be used
    when using direct validation of OCSP responses and certificate revocations.

    @see https://datatracker.ietf.org/doc/html/rfc6960
    @see https://datatracker.ietf.org/doc/html/rfc6961

    Args:
        timeout: Seconds to wait for the issuer and OCSP responder HTTP
            requests. None waits indefinitely.
    """

    def __init__(self, sock, host, port, ca_certs=None, timeout=None):
        self.SOCK = sock
        self.HOST = host
        self.PORT = port
        self.CA_CERTS = ca_certs
        self.TIMEOUT = timeout

    def _bin2ascii(self, der):
        """Convert SSL certificates in a binary (DER) format to ASCII PEM."""

        pem = ssl.DER_cert_to_PEM_cert(der)
        cert = x509.load_pem_x509_certificate(pem.encode(), backends.default_backend())
        return cert

    def components_from_socket(self):
        """This function returns the certificate, primary issuer, and primary ocsp
        server in the chain for a socket already wrapped with ssl.
        """

        # convert the binary certificate to text
        der = self.SOCK.getpeercert(True)
        if der is False:
            raise ConnectionError("no certificate found for ssl peer")
        cert = self._bin2ascii(der)
        return self._certificate_components(cert)

    def _certificate_components(self, cert):
        """Given an SSL certificate, retract the useful components for
        validating the certificate status with an OCSP server.

        Args:
            cert ([bytes]): A PEM encoded ssl certificate
        """

        try:
            aia = cert.extensions.get_extension_for_oid(
                x509.oid.ExtensionOID.AUTHORITY_INFORMATION_ACCESS
            ).value
        except cryptography.x509.extensions.ExtensionNotFound:
            raise ConnectionError("No AIA information present in ssl certificate")

        # fetch certificate issuers
        issuers = [
            i
            for i in aia
            if i.access_method == x509.oid.AuthorityInformationAccessOID.CA_ISSUERS
        ]
        try:
            issuer = issuers[0].access_location.value
        except IndexError:
            issuer = None

        # now, the series of ocsp server entries
        ocsps = [
            i
            for i in aia
            if i.access_method == x509.oid.AuthorityInformationAccessOID.OCSP
        ]

        try:
            ocsp = ocsps[0].access_location.value
        except IndexError:
            raise ConnectionError("no ocsp servers in certificate")

        return cert, issuer, ocsp

    def components_from_direct_connection(self):
        """Return the certificate, primary issuer, and primary ocsp server
        from the host defined by the socket. This is useful in cases where
        different certificates are occasionally presented.
        """

        pem = ssl.get_server_certificate((self.HOST, self.PORT), ca_certs=self.CA_CERTS)
        cert = x509.load_pem_x509_certificate(pem.encode(), backends.default_backend())
        return self._certificate_components(cert)

    def build_certificate_url(self, server, cert, issuer_cert):
        """Return the complete url to the ocsp"""
        orb = ocsp.OCSPRequestBuilder()

        # add_certificate returns an initialized OCSPRequestBuilder
        orb = orb.add_certificate(
            cert, issuer_cert, cryptography.hazmat.primitives.hashes.SHA256()
        )
        request = orb.build()

        path = base64.b64encode(
            request.public_bytes(hazmat.primitives.serialization.Encoding.DER)
        )
        # RFC 6960 Appendix A.1: the base64 is url-encoded and appended to the
        # responder url.
        if not server.endswith("/"):
            server += "/"
        url = server + quote(path.decode("ascii"), safe="")
        return url

    def check_certificate(self, server, cert, issuer_url):
        """Checks the validity of an ocsp server for an issuer"""

        r = requests.get(issuer_url, timeout=self.TIMEOUT)
        if not r.ok:
            raise ConnectionError("failed to fetch issuer certificate")
        der = r.content
        issuer_cert = self._bin2ascii(der)

        ocsp_url = self.build_certificate_url(server, cert, issuer_cert)

        # HTTP 1.1 mandates the addition of the Host header in ocsp responses
        header = {
            "Host": urlparse(ocsp_url).netloc,
            "Content-Type": "application/ocsp-request",
        }
        r = requests.get(ocsp_url, headers=header, timeout=self.TIMEOUT)
        if not r.ok:
            raise ConnectionError("failed to fetch ocsp certificate")
        return _check_certificate(issuer_cert, cert, r.content, True)

    def is_valid(self):
        """Returns the validity of the certificate wrapping our socket.
        This first retrieves for validate the certificate, issuer_url,
        and ocsp_server for certificate validate. Then retrieves the
        issuer certificate from the issuer_url, and finally checks
        the validity of OCSP revocation status.
        """

        # validate the certificate. An UNAUTHORIZED response fails closed:
        # OCSP error statuses are unsigned, and asking again about the same
        # certificate would send the responder the identical request.
        cert, issuer_url, ocsp_server = self.components_from_socket()
        if issuer_url is None:
            raise ConnectionError("no issuers found in certificate chain")
        return self.check_certificate(ocsp_server, cert, issuer_url)
