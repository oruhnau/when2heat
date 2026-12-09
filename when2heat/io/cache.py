"""Cache for intermediate results in the interim directory.

Each entry is stored as ``<name>.pkl`` plus ``<name>.json`` with a fingerprint of the settings
it was computed with. ``load`` only returns an entry if the fingerprint matches, so changing
countries, years or model parameters never silently reuses stale results. Code changes are not
part of the fingerprint: after changing computation code, run without --resume.

Pickles are tied to the pandas version that wrote them; entries from another pandas major.minor
version are recomputed. Since Phase 4 only small national results are cached per country, so the
format is not performance critical.
"""

import hashlib
import json
import logging
import pickle
from datetime import datetime
from pathlib import Path

import pandas as pd

log = logging.getLogger(__name__)


def _major_minor(version):
    return tuple(str(version).split('.')[:2])


def fingerprint(settings):
    """Short hash of a JSON-serialisable settings dict."""
    text = json.dumps(settings, sort_keys=True, default=str)
    return hashlib.sha1(text.encode('utf-8')).hexdigest()[:12]


class Cache:

    def __init__(self, directory, enabled=True):
        self.directory = Path(directory)
        self.enabled = enabled

    def _paths(self, name):
        return self.directory / (name + '.pkl'), self.directory / (name + '.json')

    def load(self, name, settings):
        """Return the cached object, or None if missing, disabled or computed with other settings."""
        if not self.enabled:
            return None
        data_path, meta_path = self._paths(name)
        if not (data_path.exists() and meta_path.exists()):
            return None
        with open(str(meta_path), encoding='utf-8') as f:
            meta = json.load(f)
        if meta.get('fingerprint') != fingerprint(settings):
            log.info('Cache %s exists but was computed with other settings, recomputing', name)
            return None
        if _major_minor(meta.get('pandas')) != _major_minor(pd.__version__):
            log.info('Cache %s was written with pandas %s (now %s), recomputing',
                     name, meta.get('pandas'), pd.__version__)
            return None
        log.info('Loading %s from cache (%s)', name, meta.get('created'))
        with open(str(data_path), 'rb') as f:
            return pickle.load(f)

    def save(self, name, obj, settings):
        if not self.enabled:
            return
        self.directory.mkdir(parents=True, exist_ok=True)
        data_path, meta_path = self._paths(name)
        with open(str(data_path), 'wb') as f:
            pickle.dump(obj, f, protocol=pickle.HIGHEST_PROTOCOL)
        meta = {
            'fingerprint': fingerprint(settings),
            'settings': settings,
            'created': datetime.now().isoformat(timespec='seconds'),
            'pandas': pd.__version__,
        }
        with open(str(meta_path), 'w', encoding='utf-8') as f:
            json.dump(meta, f, indent=2, sort_keys=True, default=str)
        log.info('Saved %s to cache', name)
