"""Read immutable shadow models without importing a worker or capture process."""
import hashlib
import json
import math
import re

from . import learning_model


def _finite(value):
    return type(value) in (int, float) and math.isfinite(value)


def model_path(folder, model_id):
    if not isinstance(model_id, str) or re.fullmatch(r'[A-Za-z0-9_-]{1,128}', model_id) is None:
        raise ValueError('MODEL_ARTIFACT_ID_INVALID')
    return folder / 'models' / (model_id + '.json')


def load_artifact(folder, model_id, expected_sha):
    path = model_path(folder, model_id)
    content = path.read_bytes()
    if len(content) > 2_000_000 or hashlib.sha256(content).hexdigest() != expected_sha:
        raise ValueError('MODEL_ARTIFACT_INTEGRITY')
    artifact = json.loads(content)
    model = artifact.get('model')
    if not isinstance(model, dict) or model.get('candidate_id') != model_id:
        raise ValueError('MODEL_ARTIFACT_INTEGRITY')
    barrier = artifact.get('prospective_not_before')
    if not _finite(barrier) or barrier <= model.get('created_at', float('inf')):
        raise ValueError('MODEL_REGISTRATION_BARRIER_INVALID')
    learning_model.predict(model, [0.0] * (len(learning_model.FEATURE_NAMES) - 1) + [1.0])
    return artifact
