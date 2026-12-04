"""Telegram setup tests never access actual credentials, Telegram or user chats."""
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from signaldesk import credentials as cred
from signaldesk import telegram_setup as setup
from tests.test_credentials import FakeAPI


class GenericCredentialTests(unittest.TestCase):
    def test_telegram_target_is_distinct_and_openai_wrappers_preserve_target(self):
        api = FakeAPI()
        with patch.object(cred, "_get_api", return_value=api), patch.object(
                cred, "_last_error", side_effect=lambda: api.last_error):
            cred.save_secret(setup.DEFAULT_TOKEN_TARGET, "fake-token")
            self.assertEqual(api.saved_fields[0], setup.DEFAULT_TOKEN_TARGET)
            self.assertEqual(cred.load_secret(setup.DEFAULT_TOKEN_TARGET), "fake-token")
            self.assertEqual(api.read_arguments[0], setup.DEFAULT_TOKEN_TARGET)
            cred.delete_secret(setup.DEFAULT_TOKEN_TARGET)
            self.assertEqual(api.delete_arguments[0], setup.DEFAULT_TOKEN_TARGET)
            cred.save_api_key("openai-fake")
            self.assertEqual(api.saved_fields[0], cred.CREDENTIAL_TARGET)

    def test_invalid_target_never_reaches_credential_backend(self):
        with patch.object(cred, "_get_api") as backend:
            for target in (None, "", "OtherApp/Key", "SignalDesk/", "SignalDesk/a\0b", "SignalDesk/a\nb"):
                for function, args in ((cred.save_secret, (target, "fake")),
                                       (cred.load_secret, (target,)), (cred.delete_secret, (target,))):
                    with self.subTest(target=repr(target), function=function.__name__):
                        with self.assertRaises(cred.CredentialError):
                            function(*args)
            backend.assert_not_called()


class FakeClock:
    def __init__(self):
        self.value = 100.0

    def now(self):
        return self.value

    def sleep(self, seconds):
        self.value += seconds


def start_message(chat_id=123, *, text="/start signaldesk_abcdefghijklmnop", kind="private", sender_id=None):
    return {"update_id": 7, "message": {"chat": {"id": chat_id, "type": kind},
            "from": {"id": chat_id if sender_id is None else sender_id, "is_bot": False}, "text": text}}


class FakeClient:
    def __init__(self, token):
        self.token = token
        self.calls = []
        self.updates = [start_message()]
        self.webhook = ""

    def call(self, method, payload):
        self.calls.append((method, dict(payload)))
        if method == "getMe":
            return {"id": 42, "is_bot": True, "username": "SignalDeskTestBot"}
        if method == "getWebhookInfo":
            return {"url": self.webhook}
        if method == "getUpdates":
            return self.updates
        if method == "sendMessage":
            return {"message_id": 90}
        raise AssertionError(method)


class SetupTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.folder = Path(self.temp.name)
        self.client = FakeClient("fake-secret-token")
        self.clock = FakeClock()
        self.saved = Mock()
        self.output = []
        self.options = dict(folder=self.folder, client_factory=lambda token: self.client,
                            token_input=lambda prompt: "fake-secret-token", input_fn=lambda prompt: "",
                            output_fn=self.output.append, clock=self.clock.now, sleep=self.clock.sleep,
                            nonce_factory=lambda: "abcdefghijklmnop", timeout=5,
                            save_token_fn=self.saved)
        self.environment = patch.dict(setup.os.environ, {setup.TOKEN_ENV: "fake-secret-token"})
        self.environment.start()
        self.addCleanup(self.environment.stop)

    def test_pairing_sends_only_to_matching_private_chat_and_config_has_no_token(self):
        self.client.updates = [start_message(999, text="/start wrong"),
                               start_message(-20, kind="group"), start_message(123)]
        result = setup.configure(**self.options)
        self.assertEqual(result, {"version": 1, "chat_id": 123, "bot_id": 42,
                                  "bot_username": "SignalDeskTestBot"})
        self.assertEqual(setup.load_config(self.folder), result)
        self.assertNotIn("fake-secret-token", (self.folder / "config.json").read_text())
        self.assertNotIn("fake-secret-token", "\n".join(self.output))
        self.assertEqual(self.client.calls[-1][0], "sendMessage")
        self.assertEqual(self.client.calls[-1][1]["chat_id"], 123)
        self.assertEqual(self.client.calls[2], ("getUpdates", {"timeout": 0, "limit": 100}))
        if setup.os.name == "nt":
            self.saved.assert_called_once_with(setup.DEFAULT_TOKEN_TARGET, "fake-secret-token")

    def test_webhook_is_left_untouched_and_no_test_message_or_config_is_written(self):
        self.client.webhook = "https://example.invalid/existing"
        with self.assertRaisesRegex(setup.SetupError, "BOT_ALREADY_USES_WEBHOOK"):
            setup.configure(**self.options)
        self.assertEqual([method for method, payload in self.client.calls], ["getMe", "getWebhookInfo"])
        self.assertFalse((self.folder / "config.json").exists())
        self.saved.assert_not_called()

    def test_wrong_sender_group_bot_or_command_never_pair(self):
        bot_message = start_message()
        bot_message["message"]["from"]["is_bot"] = True
        self.client.updates = [start_message(sender_id=321), start_message(kind="group"),
                               start_message(text="/start old"), bot_message]
        with self.assertRaisesRegex(setup.SetupError, "PAIRING_TIMEOUT"):
            setup.configure(**self.options)
        self.assertEqual(self.clock.value, 105)
        self.assertFalse((self.folder / "config.json").exists())
        self.assertFalse(any(method == "sendMessage" for method, payload in self.client.calls))

    def test_two_matching_users_are_rejected_without_sending(self):
        self.client.updates = [start_message(123), start_message(456)]
        with self.assertRaisesRegex(setup.SetupError, "PAIRING_AMBIGUOUS"):
            setup.configure(**self.options)
        self.saved.assert_not_called()
        self.assertFalse(any(method == "sendMessage" for method, payload in self.client.calls))

    def test_full_queue_without_pairing_code_is_not_consumed_or_polled_forever(self):
        self.client.updates = [start_message(text="/start old") for _ in range(100)]
        with self.assertRaisesRegex(setup.SetupError, "PAIRING_QUEUE_FULL"):
            setup.configure(**self.options)
        update_calls = [payload for method, payload in self.client.calls if method == "getUpdates"]
        self.assertEqual(update_calls, [{"timeout": 0, "limit": 100}])
        self.assertEqual(self.clock.value, 100)
        self.assertFalse(any(method in ("sendMessage", "deleteWebhook", "setWebhook")
                             for method, payload in self.client.calls))
        self.assertFalse((self.folder / "config.json").exists())
        self.saved.assert_not_called()

    def test_full_queue_with_matching_code_still_pairs_normally(self):
        self.client.updates = [start_message(text="/start old") for _ in range(99)] + [start_message()]
        result = setup.configure(**self.options)
        self.assertEqual(result["chat_id"], 123)

    def test_full_queue_cli_explains_safe_next_steps_without_exception_text(self):
        with patch.object(setup, "configure", side_effect=setup.SetupError("PAIRING_QUEUE_FULL")), \
                patch("builtins.print") as output:
            self.assertEqual(setup.main([]), 1)
        text = "\n".join(call.args[0] for call in output.call_args_list)
        self.assertIn("PAIRING_QUEUE_FULL", text)
        self.assertIn("отдельного нового бота", text)
        self.assertIn("штатном приложении", text)

    def test_failure_sending_test_never_persists_partial_configuration(self):
        original = self.client.call
        def fail(method, payload):
            if method == "sendMessage":
                raise RuntimeError("fake uncertain send")
            return original(method, payload)
        self.client.call = fail
        with self.assertRaises(RuntimeError):
            setup.configure(**self.options)
        self.assertFalse((self.folder / "config.json").exists())
        self.saved.assert_not_called()

    def test_unknown_fields_cannot_leak_token_into_configuration(self):
        config = {"version": 1, "chat_id": 123, "bot_id": 42, "bot_username": "TestBot"}
        with self.assertRaisesRegex(setup.SetupError, "INVALID_CONFIG"):
            setup.write_config({**config, "token": "fake-secret-token"}, self.folder)
        self.assertEqual(list(self.folder.iterdir()), [])

    def test_missing_malformed_and_invalid_identifier_config_rejected(self):
        with self.assertRaisesRegex(setup.SetupError, "CONFIG_MISSING"):
            setup.load_config(self.folder)
        path = self.folder / "config.json"
        for content in ("[]", "not json", json.dumps({"version": 1, "chat_id": True,
                "bot_id": 42, "bot_username": "TestBot"})):
            path.write_text(content, encoding="utf-8")
            with self.assertRaisesRegex(setup.SetupError, "INVALID_CONFIG"):
                setup.load_config(self.folder)

    def test_env_token_does_not_read_any_windows_credentials(self):
        with patch.object(setup, "load_secret") as load:
            self.assertEqual(setup.load_token(), "fake-secret-token")
        load.assert_not_called()


if __name__ == "__main__":
    unittest.main()
