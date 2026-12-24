"""Locate the existing data root without creating or resolving directories."""
import os
from pathlib import Path


def data_folder():
    if os.name == 'nt':
        return Path(os.environ.get('LOCALAPPDATA', Path.home() / 'AppData' / 'Local')) / 'SignalDesk2_3'
    return Path(os.environ.get('XDG_DATA_HOME', Path.home() / '.local' / 'share')) / 'SignalDesk2_3'
