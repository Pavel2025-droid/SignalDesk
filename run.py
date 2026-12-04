"""Desktop entry point with visible startup codes, including pythonw launches."""
import os
import sys


def _show_startup_error(message):
    if os.name == 'nt':
        try:
            import ctypes
            ctypes.windll.user32.MessageBoxW(None, message, 'Signal Desk', 0x10)
            return
        except Exception:
            pass
    print(message, file=sys.stderr)


def main():
    if sys.version_info < (3, 11):
        _show_startup_error('[SD-START-001] Требуется Python 3.11+ с Tcl/Tk. Запустите INSTALL.cmd.')
        return 1
    try:
        from signaldesk.errors import error_text, exception_code, record_error, setup_error_log
    except Exception:
        _show_startup_error('[SD-START-002] Не найден модуль диагностики. Распакуйте полный ZIP и повторите установку.')
        return 1
    try:
        setup_error_log()
    except OSError:
        # Logging must not prevent the rest of the desktop from opening.
        _show_startup_error(error_text('SD-LOG-001'))
    try:
        from signaldesk.app import App
        app = App()
        app.mainloop()
    except Exception as exc:
        default = 'SD-START-001' if isinstance(exc, ImportError) and getattr(exc, 'name', None) == 'tkinter' else 'SD-START-002'
        _show_startup_error(record_error(exception_code(exc, default), exc))
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
