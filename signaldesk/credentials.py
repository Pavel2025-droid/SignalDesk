"""Optional, current-user API-key storage using Windows Credential Manager.

Importing this module never reads credentials. There is no plaintext fallback:
on unsupported platforms callers can keep a key in memory instead.
"""
from __future__ import annotations

import ctypes
import os


CREDENTIAL_TARGET = "SignalDesk/OpenAI/APIKey"
MAX_KEY_BYTES = 2560
_CRED_TYPE_GENERIC = 1
_CRED_PERSIST_LOCAL_MACHINE = 2  # Persists for this user on this computer.
_ERROR_NOT_FOUND = 1168
_DWORD = ctypes.c_uint32
_BYTE = ctypes.c_ubyte
_BOOL = ctypes.c_int32
_LPWSTR = ctypes.c_wchar_p


class CredentialError(RuntimeError):
    """A key could not be safely saved, read or removed."""


class _FILETIME(ctypes.Structure):
    _fields_ = [("dwLowDateTime", _DWORD), ("dwHighDateTime", _DWORD)]


class _CREDENTIAL_ATTRIBUTEW(ctypes.Structure):
    _fields_ = [
        ("Keyword", _LPWSTR),
        ("Flags", _DWORD),
        ("ValueSize", _DWORD),
        ("Value", ctypes.POINTER(_BYTE)),
    ]


class _CREDENTIALW(ctypes.Structure):
    _fields_ = [
        ("Flags", _DWORD),
        ("Type", _DWORD),
        ("TargetName", _LPWSTR),
        ("Comment", _LPWSTR),
        ("LastWritten", _FILETIME),
        ("CredentialBlobSize", _DWORD),
        ("CredentialBlob", ctypes.POINTER(_BYTE)),
        ("Persist", _DWORD),
        ("AttributeCount", _DWORD),
        ("Attributes", ctypes.POINTER(_CREDENTIAL_ATTRIBUTEW)),
        ("TargetAlias", _LPWSTR),
        ("UserName", _LPWSTR),
    ]


_PCREDENTIALW = ctypes.POINTER(_CREDENTIALW)


def _get_api():
    if os.name != "nt":
        raise CredentialError(
            "Remembering API keys requires Windows Credential Manager. "
            "Use a session-only key on this computer."
        )
    try:
        api = ctypes.WinDLL("Advapi32.dll", use_last_error=True)
        api.CredWriteW.argtypes = [_PCREDENTIALW, _DWORD]
        api.CredWriteW.restype = _BOOL
        api.CredReadW.argtypes = [
            _LPWSTR, _DWORD, _DWORD, ctypes.POINTER(_PCREDENTIALW),
        ]
        api.CredReadW.restype = _BOOL
        api.CredDeleteW.argtypes = [_LPWSTR, _DWORD, _DWORD]
        api.CredDeleteW.restype = _BOOL
        api.CredFree.argtypes = [ctypes.c_void_p]
        api.CredFree.restype = None
        return api
    except (AttributeError, OSError) as exc:
        raise CredentialError("Windows Credential Manager is unavailable.") from exc


def _last_error() -> int:
    return ctypes.get_last_error()


def _encode_key(value: str) -> bytes:
    if (
        not isinstance(value, str)
        or not value
        or value != value.strip()
        or any(char in value for char in ("\r", "\n", "\0"))
    ):
        raise CredentialError("Enter a non-empty API key without surrounding whitespace.")
    try:
        encoded = value.encode("utf-8")
    except UnicodeError:
        raise CredentialError("The API key contains unsupported characters.") from None
    if len(encoded) > MAX_KEY_BYTES:
        raise CredentialError("The API key exceeds the credential storage size limit.")
    return encoded


def _validate_target(target: str) -> str:
    if (
        not isinstance(target, str)
        or not target.startswith("SignalDesk/")
        or len(target) > 256
        or len(target) <= len("SignalDesk/")
        or any(ord(char) < 32 for char in target)
        or target != target.strip()
    ):
        raise CredentialError("Invalid Signal Desk credential target.")
    return target


def save_secret(target: str, value: str) -> None:
    """Persist an explicitly supplied secret under a separate app-owned target."""
    target = _validate_target(target)
    encoded = _encode_key(value)
    api = _get_api()
    blob = ctypes.create_string_buffer(encoded, len(encoded))
    credential = _CREDENTIALW()
    credential.Type = _CRED_TYPE_GENERIC
    credential.TargetName = target
    credential.CredentialBlobSize = len(encoded)
    credential.CredentialBlob = ctypes.cast(blob, ctypes.POINTER(_BYTE))
    credential.Persist = _CRED_PERSIST_LOCAL_MACHINE
    credential.UserName = "Signal Desk"
    try:
        if not api.CredWriteW(ctypes.byref(credential), 0):
            code = _last_error()
            raise CredentialError(f"Could not save the API key (Windows error {code}).")
    finally:
        ctypes.memset(ctypes.addressof(blob), 0, len(encoded))


def load_secret(target: str) -> str | None:
    """Read one app-owned target; importing this module never reads secrets."""
    target = _validate_target(target)
    api = _get_api()
    pointer = _PCREDENTIALW()
    if not api.CredReadW(
        target, _CRED_TYPE_GENERIC, 0, ctypes.byref(pointer),
    ):
        code = _last_error()
        if code == _ERROR_NOT_FOUND:
            return None
        raise CredentialError(f"Could not read the API key (Windows error {code}).")
    try:
        if not pointer:
            raise CredentialError("The stored API credential is invalid.")
        credential = pointer.contents
        size = credential.CredentialBlobSize
        if not credential.CredentialBlob or not 0 < size <= MAX_KEY_BYTES:
            raise CredentialError("The stored API credential is invalid.")
        try:
            value = ctypes.string_at(credential.CredentialBlob, size).decode("utf-8")
            _encode_key(value)
        except (UnicodeError, CredentialError):
            raise CredentialError("The stored API credential is invalid.") from None
        return value
    finally:
        if pointer:
            api.CredFree(pointer)


def delete_secret(target: str) -> None:
    """Remove one app-owned target; a missing credential is already deleted."""
    target = _validate_target(target)
    api = _get_api()
    if not api.CredDeleteW(target, _CRED_TYPE_GENERIC, 0):
        code = _last_error()
        if code != _ERROR_NOT_FOUND:
            raise CredentialError(f"Could not remove the API key (Windows error {code}).")


def save_api_key(value: str) -> None:
    """Preserve the OpenAI credential API and its original storage target."""
    save_secret(CREDENTIAL_TARGET, value)


def load_api_key() -> str | None:
    return load_secret(CREDENTIAL_TARGET)


def delete_api_key() -> None:
    delete_secret(CREDENTIAL_TARGET)
