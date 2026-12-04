"""Local, explicit setup for SignalDesk Telegram notifications.

The token is entered without echo and is never written to the JSON configuration.
Pairing accepts only the private user who sent the newly generated start code.
No Telegram accounts, bots, webhooks, broker connections or trades are created.
"""
from __future__ import annotations

import argparse
import getpass
import json
import os
from pathlib import Path
import re
import secrets
import tempfile
import time
import warnings

from .credentials import CredentialError, load_secret, save_secret


DEFAULT_TOKEN_TARGET = "SignalDesk/Telegram/BotToken"
TOKEN_ENV = "SIGNALDESK_TELEGRAM_TOKEN"
CONFIG_KEYS = {"version", "chat_id", "bot_id", "bot_username"}


class SetupError(RuntimeError):
    """A fixed local error code; never includes network bodies or credentials."""


def default_folder() -> Path:
    local = os.environ.get("LOCALAPPDATA")
    if local:
        return Path(local) / "SignalDesk2_3" / "telegram"
    base = Path(os.environ.get("XDG_CONFIG_HOME", str(Path.home() / ".config")))
    return base / "SignalDesk" / "telegram"


def _validate_config(config: object) -> dict:
    if not isinstance(config, dict) or set(config) != CONFIG_KEYS:
        raise SetupError("INVALID_CONFIG")
    if type(config["version"]) is not int or config["version"] != 1:
        raise SetupError("INVALID_CONFIG")
    if any(type(config[key]) is not int or config[key] <= 0 for key in ("chat_id", "bot_id")):
        raise SetupError("INVALID_CONFIG")
    username = config["bot_username"]
    if not isinstance(username, str) or not re.fullmatch(r"[A-Za-z0-9_]{5,32}", username):
        raise SetupError("INVALID_CONFIG")
    return dict(config)


def load_config(folder: Path | str | None = None) -> dict:
    path = Path(folder) / "config.json" if folder is not None else default_folder() / "config.json"
    try:
        if path.stat().st_size > 16384:
            raise SetupError("INVALID_CONFIG")
        return _validate_config(json.loads(path.read_text(encoding="utf-8")))
    except FileNotFoundError:
        raise SetupError("CONFIG_MISSING") from None
    except (OSError, UnicodeError, ValueError, TypeError):
        raise SetupError("INVALID_CONFIG") from None


def write_config(config: dict, folder: Path | str | None = None) -> Path:
    """Publish only an allowlisted, token-free configuration atomically."""
    config = _validate_config(config)
    destination = Path(folder) if folder is not None else default_folder()
    destination.mkdir(parents=True, exist_ok=True, mode=0o700)
    descriptor, temporary = tempfile.mkstemp(prefix=".config-", suffix=".tmp", dir=destination)
    temporary = Path(temporary)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as output:
            json.dump(config, output, ensure_ascii=False, indent=2)
            output.write("\n")
            output.flush()
            os.fsync(output.fileno())
        path = destination / "config.json"
        os.replace(temporary, path)
        return path
    finally:
        temporary.unlink(missing_ok=True)


def load_token() -> str:
    token = os.environ.get(TOKEN_ENV)
    if token:
        return token
    if os.name == "nt":
        token = load_secret(DEFAULT_TOKEN_TARGET)
        if token:
            return token
    raise SetupError("TOKEN_MISSING")


def _read_token(prompt: str) -> str:
    # getpass's fallback can echo the secret. Require a functioning hidden input.
    with warnings.catch_warnings():
        warnings.simplefilter("error", getpass.GetPassWarning)
        try:
            return getpass.getpass(prompt)
        except (getpass.GetPassWarning, EOFError):
            raise SetupError("HIDDEN_INPUT_UNAVAILABLE") from None


def _paired_chat(updates: object, command: str) -> int | None:
    if not isinstance(updates, list):
        raise SetupError("INVALID_UPDATES")
    candidates = set()
    for update in updates:
        if not isinstance(update, dict):
            continue
        message = update.get("message")
        if not isinstance(message, dict) or message.get("text") != command:
            continue
        chat, sender = message.get("chat"), message.get("from")
        if not isinstance(chat, dict) or not isinstance(sender, dict):
            continue
        chat_id = chat.get("id")
        if (chat.get("type") == "private" and type(chat_id) is int and chat_id > 0
                and type(sender.get("id")) is int and sender["id"] == chat_id
                and sender.get("is_bot") is False):
            candidates.add(chat_id)
    if len(candidates) > 1:
        raise SetupError("PAIRING_AMBIGUOUS")
    return next(iter(candidates), None)


def configure(*, folder=None, client_factory=None, token_input=None, input_fn=None,
              output_fn=None, clock=None, sleep=None, nonce_factory=None,
              timeout=120, save_token_fn=None) -> dict:
    """Pair explicitly; injectable boundaries keep tests offline and secret-free."""
    token_input = token_input or _read_token
    input_fn, output_fn = input_fn or input, output_fn or print
    clock, sleep = clock or time.monotonic, sleep or time.sleep
    nonce_factory = nonce_factory or (lambda: secrets.token_urlsafe(18))
    save_token_fn = save_token_fn or save_secret
    if not isinstance(timeout, (int, float)) or not 0 < timeout <= 300:
        raise SetupError("INVALID_PAIRING_TIMEOUT")
    if client_factory is None:
        from .telegram_notify import TelegramClient
        client_factory = TelegramClient
    environment_token = os.environ.get(TOKEN_ENV)
    if os.name != "nt" and not environment_token:
        raise SetupError("TOKEN_ENV_REQUIRED")
    output_fn("Настройка Telegram для SignalDesk. Токен не появится в конфигурации.")
    token = environment_token or token_input("Вставьте токен BotFather (ввод скрыт): ")
    client = client_factory(token)
    bot = client.call("getMe", {})
    if (not isinstance(bot, dict) or bot.get("is_bot") is not True
            or type(bot.get("id")) is not int or bot["id"] <= 0):
        raise SetupError("INVALID_BOT")
    config = _validate_config({"version": 1, "chat_id": 1, "bot_id": bot["id"],
                               "bot_username": bot.get("username")})
    webhook = client.call("getWebhookInfo", {})
    if not isinstance(webhook, dict) or not isinstance(webhook.get("url"), str):
        raise SetupError("INVALID_WEBHOOK_INFO")
    if webhook["url"]:
        raise SetupError("BOT_ALREADY_USES_WEBHOOK")
    nonce = nonce_factory()
    if not isinstance(nonce, str) or not re.fullmatch(r"[A-Za-z0-9_-]{12,48}", nonce):
        raise SetupError("INVALID_PAIRING_CODE")
    command = "/start signaldesk_" + nonce
    output_fn("Откройте Telegram-бота https://t.me/" + config["bot_username"])
    output_fn("Отправьте ему в ЛИЧНЫЙ чат эту команду целиком:")
    output_fn(command)
    input_fn("После отправки команды нажмите Enter здесь. ")
    deadline = clock() + timeout
    while clock() < deadline:
        # No offsets or allowed_updates: do not consume another service's inbox
        # or change the bot's stored update filters while finding the pairing code.
        updates = client.call("getUpdates", {"timeout": 0, "limit": 100})
        chat_id = _paired_chat(updates, command)
        if chat_id is not None:
            break
        if len(updates) >= 100:
            raise SetupError("PAIRING_QUEUE_FULL")
        sleep(min(2, max(0, deadline - clock())))
    else:
        raise SetupError("PAIRING_TIMEOUT")
    config["chat_id"] = chat_id
    client.call("sendMessage", {
        "chat_id": chat_id,
        "text": "SignalDesk подключён. Здесь будут новые сигналы: инструмент, ↑/↓ и время прогноза на 1 минуту. Это исследовательские прогнозы; направление может оказаться ошибочным.",
        "protect_content": True,
    })
    if os.name == "nt":
        save_token_fn(DEFAULT_TOKEN_TARGET, token)
    write_config(config, folder)
    output_fn("Подключение проверено. Тестовое сообщение отправлено в ваш личный чат.")
    return config


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Подключение Telegram к SignalDesk")
    parser.add_argument("--folder", type=Path, help="Папка локальной конфигурации")
    args = parser.parse_args(argv)
    try:
        configure(folder=args.folder)
    except KeyboardInterrupt:
        print("Настройка отменена.")
        return 130
    except (SetupError, CredentialError) as error:
        code = str(error) if isinstance(error, SetupError) else "CREDENTIAL_STORAGE_ERROR"
        print("Настройка не завершена: " + code)
        if code == "PAIRING_QUEUE_FULL":
            print("У бота заполнена очередь старых сообщений. Используйте отдельного нового бота "
                  "или обработайте старую очередь в его штатном приложении, затем повторите настройку.")
        return 1
    except Exception as error:
        # Never print exception text: HTTP exceptions may contain the token URL.
        code = getattr(error, "code", "SETUP_FAILED")
        if not isinstance(code, str) or not re.fullmatch(r"[A-Z0-9_]{1,48}", code):
            code = "SETUP_FAILED"
        print("Настройка не завершена: " + code)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
