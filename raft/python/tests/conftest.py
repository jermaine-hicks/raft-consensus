import os
import sys

# Make the ``raft`` package importable when pytest is run from the repo root
# or from the python/ directory.
HERE = os.path.dirname(os.path.abspath(__file__))
PKG_ROOT = os.path.dirname(HERE)
if PKG_ROOT not in sys.path:
    sys.path.insert(0, PKG_ROOT)
