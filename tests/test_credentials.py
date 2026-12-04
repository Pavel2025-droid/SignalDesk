"""Credential Manager tests use an in-memory fake, never real credentials."""
import ctypes
import unittest
from unittest.mock import patch

from signaldesk import credentials as cred


class FakeAPI:
    def __init__(self):
        self.value = None
        self.last_error = 0
        self.freed = []
        self.saved_fields = None
        self.fail_read = None
        self.fail_write = None
        self.fail_delete = None
        self.read_size = None
        self.read_blob_null = False

    def CredWriteW(self, pointer, flags):
        if self.fail_write:
            self.last_error = self.fail_write
            return 0
        value = ctypes.cast(pointer, cred._PCREDENTIALW).contents
        self.value = ctypes.string_at(value.CredentialBlob, value.CredentialBlobSize)
        self.saved_fields = (
            value.TargetName, value.Type, value.Persist,
            value.CredentialBlobSize, value.UserName, flags,
        )
        self.write_address = ctypes.cast(value.CredentialBlob, ctypes.c_void_p).value
        return 1

    def CredReadW(self, target, kind, flags, out_pointer):
        self.read_arguments = target, kind, flags
        if self.fail_read or self.value is None:
            self.last_error = self.fail_read or 1168
            return 0
        self.blob = ctypes.create_string_buffer(self.value)
        self.read_credential = cred._CREDENTIALW()
        self.read_credential.CredentialBlobSize = (
            self.read_size if self.read_size is not None else len(self.value)
        )
        if not self.read_blob_null:
            self.read_credential.CredentialBlob = ctypes.cast(
                self.blob, ctypes.POINTER(cred._BYTE),
            )
        self.read_pointer = ctypes.pointer(self.read_credential)
        ctypes.cast(out_pointer, ctypes.POINTER(cred._PCREDENTIALW))[0] = self.read_pointer
        return 1

    def CredFree(self, pointer):
        self.freed.append(ctypes.cast(pointer, ctypes.c_void_p).value)

    def CredDeleteW(self, target, kind, flags):
        self.delete_arguments = target, kind, flags
        if self.fail_delete or self.value is None:
            self.last_error = self.fail_delete or 1168
            return 0
        self.value = None
        return 1


class CredentialsTests(unittest.TestCase):
    def setUp(self):
        self.api = FakeAPI()
        self.api_patch = patch.object(cred, "_get_api", return_value=self.api)
        self.api_patch.start()
        self.addCleanup(self.api_patch.stop)
        self.error_patch = patch.object(cred, "_last_error", side_effect=lambda: self.api.last_error)
        self.error_patch.start()
        self.addCleanup(self.error_patch.stop)

    def test_round_trip_uses_byte_count_and_current_user_persistence(self):
        value = "sk-local-ключ"
        cred.save_api_key(value)
        self.assertEqual(self.api.value, value.encode("utf-8"))
        self.assertEqual(self.api.saved_fields, (
            cred.CREDENTIAL_TARGET, 1, 2, len(value.encode("utf-8")), "Signal Desk", 0,
        ))
        self.assertEqual(cred.load_api_key(), value)
        self.assertEqual(self.api.read_arguments, (cred.CREDENTIAL_TARGET, 1, 0))
        self.assertEqual(len(self.api.freed), 1)

    def test_missing_is_none_and_delete_is_idempotent(self):
        self.assertIsNone(cred.load_api_key())
        cred.delete_api_key()
        self.assertEqual(self.api.freed, [])
        self.assertEqual(self.api.delete_arguments, (cred.CREDENTIAL_TARGET, 1, 0))

    def test_delete_only_application_credential(self):
        cred.save_api_key("sk-local")
        cred.delete_api_key()
        self.assertIsNone(cred.load_api_key())

    def test_invalid_inputs_are_rejected_before_backend(self):
        for value in (None, 42, "", " ", " leading", "trailing ", "a\rb", "a\nb", "a\0b"):
            with self.subTest(value=type(value).__name__), self.assertRaises(cred.CredentialError):
                cred.save_api_key(value)
        cred._get_api.assert_not_called()

    def test_utf8_byte_limit(self):
        with self.assertRaises(cred.CredentialError):
            cred.save_api_key("я" * (cred.MAX_KEY_BYTES // 2 + 1))
        cred.save_api_key("a" * cred.MAX_KEY_BYTES)

    def test_write_errors_never_include_key(self):
        self.api.fail_write = 5
        secret = "sk-private-test-secret"
        with self.assertRaises(cred.CredentialError) as error:
            cred.save_api_key(secret)
        self.assertIn("5", str(error.exception))
        self.assertNotIn(secret, str(error.exception))

    def test_temporary_blob_is_wiped_after_success_or_failure(self):
        for failure in (None, 5):
            self.api.fail_write = failure
            with self.subTest(failure=failure):
                with patch.object(cred.ctypes, "memset", wraps=ctypes.memset) as wipe:
                    if failure:
                        with self.assertRaises(cred.CredentialError):
                            cred.save_api_key("sk-local")
                    else:
                        cred.save_api_key("sk-local")
                self.assertEqual(wipe.call_count, 1)
                self.assertEqual(wipe.call_args.args[1:], (0, len(b"sk-local")))

    def test_read_errors_are_reported_without_freeing_unallocated_memory(self):
        self.api.fail_read = 5
        with self.assertRaises(cred.CredentialError):
            cred.load_api_key()
        self.assertEqual(self.api.freed, [])

    def test_delete_error_is_not_ignored(self):
        self.api.fail_delete = 5
        with self.assertRaises(cred.CredentialError):
            cred.delete_api_key()

    def test_invalid_blob_is_freed_even_when_decode_fails(self):
        self.api.value = b"\xff"
        with self.assertRaises(cred.CredentialError):
            cred.load_api_key()
        self.assertEqual(len(self.api.freed), 1)

    def test_oversized_or_null_blob_is_rejected_and_freed(self):
        self.api.value = b"sk-test"
        for size, null in ((cred.MAX_KEY_BYTES + 1, False), (0, False), (7, True)):
            self.api.read_size = size
            self.api.read_blob_null = null
            with self.subTest(size=size, null=null), self.assertRaises(cred.CredentialError):
                cred.load_api_key()
        self.assertEqual(len(self.api.freed), 3)

    def test_windows_structure_uses_fixed_width_dwords(self):
        self.assertEqual(ctypes.sizeof(cred._DWORD), 4)
        self.assertEqual(ctypes.sizeof(cred._FILETIME), 8)
        if ctypes.sizeof(ctypes.c_void_p) == 8:
            self.assertEqual(ctypes.sizeof(cred._CREDENTIALW), 80)
            self.assertEqual(cred._CREDENTIALW.CredentialBlob.offset, 40)
        else:
            self.assertEqual(ctypes.sizeof(cred._CREDENTIALW), 52)
            self.assertEqual(cred._CREDENTIALW.CredentialBlob.offset, 28)


class PlatformTests(unittest.TestCase):
    def test_non_windows_has_clear_error_without_loading_dll(self):
        with patch.object(cred.os, "name", "posix"):
            with self.assertRaisesRegex(cred.CredentialError, "Windows Credential Manager"):
                cred._get_api()

    def test_windows_api_signatures_are_configured_without_real_dll(self):
        with patch.object(cred.os, "name", "nt"):
            with patch.object(cred.ctypes, "WinDLL", create=True) as loader:
                api = cred._get_api()
                loader.assert_called_once_with("Advapi32.dll", use_last_error=True)
        self.assertIs(api.CredWriteW.restype, cred._BOOL)
        self.assertEqual(api.CredWriteW.argtypes, [cred._PCREDENTIALW, cred._DWORD])
        self.assertEqual(api.CredReadW.argtypes, [
            cred._LPWSTR, cred._DWORD, cred._DWORD, ctypes.POINTER(cred._PCREDENTIALW),
        ])
        self.assertEqual(api.CredDeleteW.argtypes, [cred._LPWSTR, cred._DWORD, cred._DWORD])
        self.assertEqual(api.CredFree.argtypes, [ctypes.c_void_p])
        self.assertIsNone(api.CredFree.restype)


if __name__ == "__main__":
    unittest.main()
