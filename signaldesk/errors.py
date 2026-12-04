"""Stable error codes and a local diagnostic log that excludes exception text.

Nothing is written on import. Call setup_error_log() explicitly at startup.
Only UTC time, registered code, exception type and sanitized stack locations are
logged. API keys, exception messages, payloads, locals and full paths are omitted.
"""
from __future__ import annotations

import logging
from logging.handlers import RotatingFileHandler
import ntpath
import os
from pathlib import Path
import re
import threading
from datetime import datetime, timezone
from types import MappingProxyType


_CATALOG = {
    "SD-START-003": ("Signal Desk уже запущен.", "Используйте открытое окно программы или закройте его перед повторным запуском."),
    "SD-LIVE-001": ("Не удалось обработать поток котировок.", "Отключите поток и выберите свежий HAR демосчёта. Проверьте доступ к локальной базе."),
    "SD-START-001": ("Не найдена подходящая среда запуска Python.", "Запустите INSTALL.cmd и проверьте наличие Python 3.11+ с Tkinter."),
    "SD-START-002": ("Не удалось запустить приложение.", "Повторите установку и откройте журнал ошибок."),
    "SD-DB-001": ("Не удалось открыть или обновить базу данных.", "Закройте вторую копию приложения и проверьте доступ к папке данных."),
    "SD-UI-001": ("Не удалось создать интерфейс приложения.", "Проверьте наличие Tkinter и повторите установку."),
    "SD-UI-999": ("Непредвиденная ошибка интерфейса.", "Повторите действие; если ошибка повторяется, передайте код и журнал для анализа."),
    "SD-ANALYTICS-001": ("Не удалось рассчитать локальную статистику.", "Проверьте импортированные данные и повторите обновление."),
    "SD-CHART-001": ("Не удалось построить график.", "Выберите актив с котировками одного источника и обновите график."),
    "SD-SIGNAL-001": ("Не удалось рассчитать или сохранить сигнал.", "Проверьте наличие свежих исторических котировок и повторите расчёт."),
    "SD-IMPORT-001": ("Не удалось импортировать котировки.", "Проверьте CSV: обязательные поля asset, ts, price и положительные конечные цены."),
    "SD-NEWS-001": ("Не удалось импортировать новости.", "Проверьте обязательные поля CSV и порядок временных меток публикации и получения."),
    "SD-PAYOUT-001": ("Не удалось сохранить выплату.", "Выберите актив с котировками и введите коэффициент от 0 до 1, например 0.92."),
    "SD-PAPER-001": ("Не удалось открыть виртуальную сделку.", "Рассчитайте новый сигнал и проверьте ставку, выплату и доступный PAPER-баланс."),
    "SD-SETTLE-001": ("Не удалось проверить экспирации.", "Проверьте данные и повторите действие. Без котировки у экспирации сделка остаётся открытой."),
    "SD-KEY-001": ("Не удалось прочитать сохранённый API-ключ.", "Введите ключ для текущего сеанса или проверьте Диспетчер учётных данных Windows."),
    "SD-KEY-002": ("Не удалось сохранить API-ключ.", "Проверьте ключ и доступ к Диспетчеру учётных данных Windows либо используйте ключ только в сеансе."),
    "SD-KEY-003": ("Не удалось удалить сохранённый API-ключ.", "Повторите удаление либо удалите запись SignalDesk/OpenAI/APIKey в Диспетчере учётных данных Windows."),
    "SD-REPORT-001": ("Не удалось подготовить данные для отчёта.", "Выберите актив, проверьте базу данных и повторите действие."),
    "SD-REPORT-002": ("Не удалось сохранить отчёт.", "Выберите доступную для записи папку и повторите сохранение."),
    "SD-AUTO-001": ("Неверно задан интервал автоматического анализа.", "Введите целое число от 5 до 1440 минут."),
    "SD-API-001": ("Проверьте API-ключ, модель и настройки запроса.", "Укажите действующий ключ OpenAI и доступную вашему проекту модель."),
    "SD-API-401": ("OpenAI не принял API-ключ.", "Проверьте ключ и его действительность в вашем API-проекте."),
    "SD-API-403": ("Доступ к OpenAI API или выбранной модели запрещён.", "Проверьте права API-проекта, модели и доступность сервиса для вашей учётной записи."),
    "SD-API-429": ("Достигнут лимит запросов или средств OpenAI API.", "Проверьте баланс и лимиты API-проекта; при временном ограничении повторите запрос позже."),
    "SD-API-500": ("OpenAI API вернул ошибку запроса или сервера.", "Повторите запрос позже. Автоматический повтор платного запроса не выполняется."),
    "SD-API-002": ("Истекло время ожидания OpenAI API.", "Проверьте соединение. Перед повтором учтите, что предыдущий запрос мог быть обработан сервисом."),
    "SD-API-003": ("Не удалось установить соединение с OpenAI API.", "Проверьте интернет-соединение, системное время и доступ к api.openai.com по HTTPS."),
    "SD-API-004": ("OpenAI API вернул некорректный или неподдерживаемый ответ.", "Проверьте выбранную модель и повторите анализ позже."),
    "SD-API-005": ("OpenAI API не вернул завершённый текст анализа.", "Проверьте модель и объём данных; повторный запрос выполняйте вручную."),
    "SD-API-006": ("Перенаправление API-запроса отклонено.", "Запросы разрешены только к официальному HTTPS-адресу OpenAI; проверьте сеть."),
    "SD-API-007": ("Объём данных или ответа превышает допустимый предел.", "Выберите меньший объём данных и повторите подготовку отчёта."),
    "SD-LOG-001": ("Локальный журнал ошибок недоступен.", "Проверьте свободное место и доступ к папке данных приложения."),
    "SD-INSTALL-001": ("Не найдены файлы установочного пакета.", "Полностью распакуйте архив в новую папку и запустите INSTALL.cmd из неё."),
    "SD-INSTALL-002": ("Не удалось найти или установить Python с Tkinter.", "Установите Python 3.11+ с Tkinter и повторите INSTALL.cmd."),
    "SD-INSTALL-003": ("Не удалось скопировать или проверить файлы приложения.", "Закройте приложение, проверьте права и свободное место, затем повторите установку."),
    "SD-INSTALL-004": ("Не удалось создать среду Python для приложения.", "Проверьте установленный Python и доступ к папке установки."),
    "SD-INSTALL-005": ("Не удалось создать ярлыки приложения.", "Запустите START_WINDOWS.bat из папки установки или повторите установку."),
    "SD-INSTALL-999": ("Непредвиденная ошибка установки.", "Сохраните код ошибки, проверьте пакет и повторите установку."),
}

# Public, read-only registries for UI, API and packaging checks.
ERROR_CODES = MappingProxyType({code: item[0] for code, item in _CATALOG.items()})
ERROR_FIXES = MappingProxyType({code: item[1] for code, item in _CATALOG.items()})
DEFAULT_CODE = "SD-UI-999"
MAX_LOG_BYTES = 256 * 1024
LOG_BACKUP_COUNT = 3
MAX_LOG_READ_BYTES = 64 * 1024

_logger = logging.getLogger("signaldesk.errors")
_logger.propagate = False
_logger.setLevel(logging.ERROR)
_lock = threading.RLock()
_handler = None
_log_path = None


def _known_code(code, fallback=DEFAULT_CODE):
    try:
        if isinstance(code, str) and code in ERROR_CODES:
            return code
        if isinstance(fallback, str) and fallback in ERROR_CODES:
            return fallback
    except BaseException:
        pass
    return DEFAULT_CODE


def error_text(code) -> str:
    """Return a registered, user-facing message; unknown codes use SD-UI-999."""
    registered = _known_code(code)
    return f"[{registered}] {ERROR_CODES[registered]}"


def exception_code(exc, default=DEFAULT_CODE) -> str:
    """Honor only a registered .code attribute; never use an exception message."""
    fallback = _known_code(default)
    try:
        return _known_code(getattr(exc, "code", None), fallback)
    except BaseException:
        return fallback


def _component(value, fallback="unknown"):
    if not isinstance(value, str):
        return fallback
    cleaned = re.sub(r"[^A-Za-z0-9_.-]", "_", value)[:80]
    return cleaned or fallback


def _safe_details(exc):
    if exc is None:
        return "type=none stack=none"
    name = _component(type(exc).__name__, "Exception")
    frames = []
    if isinstance(exc, BaseException):
        trace = BaseException.__getattribute__(exc, "__traceback__")
        count = 0
        while trace is not None and count < 64:
            code = trace.tb_frame.f_code
            filename = _component(ntpath.basename(code.co_filename), "unknown.py")
            function = _component(code.co_name)
            frames.append(f"{filename}:{max(0, int(trace.tb_lineno))}:{function}")
            trace = trace.tb_next
            count += 1
    return f"type={name} stack=" + (";".join(frames[-8:]) or "none")


class _QuietRotatingHandler(RotatingFileHandler):
    def handleError(self, record):
        # Logging must never print raw diagnostic tracebacks or block the UI
        # when the disk is full, a file is locked, or rotation fails.
        pass


def setup_error_log(directory=None) -> Path:
    """Enable a 256-KiB rotating log (three backups), or raise OSError.

    The default is %LOCALAPPDATA%/SignalDesk2_3/errors.log on Windows. A caller
    may supply a directory explicitly, including isolated test directories.
    """
    global _handler, _log_path
    if directory is None:
        directory = Path(os.environ.get("LOCALAPPDATA") or Path.home()) / "SignalDesk2_3"
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    path = directory / "errors.log"
    handler = _QuietRotatingHandler(
        path, maxBytes=MAX_LOG_BYTES, backupCount=LOG_BACKUP_COUNT,
        encoding="utf-8", delay=False,
    )
    handler.setFormatter(logging.Formatter("%(message)s"))
    with _lock:
        previous = _handler
        if previous is not None:
            _logger.removeHandler(previous)
        _handler = handler
        _log_path = path
        _logger.addHandler(handler)
        if previous is not None:
            previous.close()
    return path


def record_error(code, exc=None) -> str:
    """Return a safe message and optionally log metadata; this never raises."""
    registered = _known_code(code)
    message = f"[{registered}] {ERROR_CODES[registered]}"
    try:
        with _lock:
            if _handler is not None:
                stamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                _logger.error(f"{stamp} [{registered}] {_safe_details(exc)}")
    except BaseException:
        pass
    return message


def read_error_log() -> str:
    """Read at most 64 KiB from the active log; no log yet returns an empty str."""
    with _lock:
        if _log_path is None:
            return ""
        try:
            with _log_path.open("rb") as stream:
                size = stream.seek(0, os.SEEK_END)
                start = max(0, size - MAX_LOG_READ_BYTES)
                stream.seek(start)
                data = stream.read(MAX_LOG_READ_BYTES)
        except FileNotFoundError:
            return ""
    if start:
        # The tail can begin inside a UTF-8 sequence or a partial line.
        data = data.partition(b"\n")[2]
    return data.decode("utf-8", errors="replace")
