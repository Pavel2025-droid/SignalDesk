"""Immutable startup fingerprints for future runs, without retroactive tagging.

Disk hashes describe files read at startup; they do not prove which source was
previously imported. Separate marshal hashes identify the actual loaded code
objects (including filename/line metadata), not normalized semantic equivalence.
"""
from datetime import datetime,timezone
import hashlib
import json
import marshal
import math
import os
from pathlib import Path
import platform
import sys
import time
import uuid


CRITICAL_FILES=('night.py','model_validation.py','decision_quality.py','signal_receipts.py',
                'signal_selection.py','execution_guard.py','staking.py','live.py',
                'subscription_schedule.py','runtime_provenance.py',
                'data_paths.py','atomic_files.py','model_artifacts.py')


def loaded_code_hash(function):
    code=getattr(function,'__code__',None)
    if code is None:
        raise ValueError('A loaded Python function is required for provenance')
    return dict(sha256=hashlib.sha256(marshal.dumps(code)).hexdigest(),
                module=function.__module__,qualname=function.__qualname__,
                filename=code.co_filename,first_line=code.co_firstlineno,
                format='marshal_code_object_including_filename_and_line_metadata')


def capture_runtime(folder,functions,*,source_files=None,now=None,context=None):
    now=time.time() if now is None else now
    if type(now) not in (int,float) or not math.isfinite(now) or now<0:
        raise ValueError('A finite startup timestamp is required')
    if not isinstance(functions,dict) or not functions:
        raise ValueError('Loaded function fingerprints are required')
    sources={}
    paths=source_files if source_files is not None else [Path(__file__).with_name(name) for name in CRITICAL_FILES]
    for raw_path in paths:
        path=Path(raw_path).resolve()
        try:
            payload=path.read_bytes()
            sources[str(path)]=dict(sha256=hashlib.sha256(payload).hexdigest(),bytes=len(payload),status='read_at_startup')
        except OSError:
            sources[str(path)]=dict(sha256=None,status='unavailable_at_startup')
    runtime_id=uuid.uuid4().hex
    record=dict(schema_version=1,runtime_id=runtime_id,
        startup_utc=datetime.fromtimestamp(now,timezone.utc).isoformat(),startup_ts=now,
        python_version=platform.python_version(),python_implementation=platform.python_implementation(),
        executable=sys.executable,process_id=os.getpid(),
        loaded_functions={name:loaded_code_hash(function) for name,function in sorted(functions.items())},
        startup_disk_sources=sources,source_capture_complete=bool(sources) and all(item['sha256'] for item in sources.values()),
        loaded_context=dict(context or {}),
        interpretation='Loaded code-object hashes and startup disk hashes are distinct evidence; disk may have been edited after import.',
        historical_backfill=False)
    folder=Path(folder);folder.mkdir(parents=True,exist_ok=True)
    path=folder/('runtime_'+runtime_id+'.json')
    # Exclusive creation preserves prior runs. No subsequent status update edits this file.
    with path.open('x',encoding='utf-8') as stream:
        json.dump(record,stream,ensure_ascii=False,indent=2,allow_nan=False)
        stream.write('\n');stream.flush();os.fsync(stream.fileno())
    return record
