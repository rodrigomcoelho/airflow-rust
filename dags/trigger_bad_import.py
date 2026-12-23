"""Triggerer fixture: exits while the trigger class is loaded, without breaking DAG parsing.

The DAG processor imports every module in this folder too, so the exit happens on the class
attribute access the runner does (`import_string`), never at module import time.
"""

import sys


def __getattr__(name):
    if name == "BadTrigger":
        sys.exit("bad trigger module")
    raise AttributeError(name)
