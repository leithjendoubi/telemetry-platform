"""Host settings of the pipeline's own process.

Windows 11 puts background processes without a window into "efficiency mode" (EcoQoS power throttling: low
clock speed, efficiency cores). The pipeline runs like that when started from a tool or scheduler, and then
every timing is wrong: in week 13 one predict_proba call measured 10 ms (p99 49-57 ms) instead of 3.3 ms
(p99 6.9 ms), so the serving-budget check of ML-13 refused the HistGradientBoosting model and a training run
selected another one. The process opts out of the throttling for ITSELF only (SetProcessInformation,
ProcessPowerThrottling); nothing else on the machine changes.
"""

from __future__ import annotations

import ctypes
import sys

_PROCESS_POWER_THROTTLING = 4  # PROCESS_INFORMATION_CLASS.ProcessPowerThrottling
_EXECUTION_SPEED = 0x1  # PROCESS_POWER_THROTTLING_EXECUTION_SPEED


class _PowerThrottlingState(ctypes.Structure):
    _fields_ = [("Version", ctypes.c_ulong), ("ControlMask", ctypes.c_ulong), ("StateMask", ctypes.c_ulong)]


def disable_power_throttling() -> bool | None:
    """True if this process now runs unthrottled, False if Windows refused, None off Windows."""
    if sys.platform != "win32":
        return None
    from ctypes import wintypes

    kernel32 = ctypes.WinDLL("kernel32")
    kernel32.GetCurrentProcess.restype = wintypes.HANDLE
    kernel32.SetProcessInformation.argtypes = [wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD]
    kernel32.SetProcessInformation.restype = wintypes.BOOL
    state = _PowerThrottlingState(1, _EXECUTION_SPEED, 0)  # controlled, and not throttled
    ok = kernel32.SetProcessInformation(
        kernel32.GetCurrentProcess(), _PROCESS_POWER_THROTTLING, ctypes.byref(state), ctypes.sizeof(state)
    )
    return bool(ok)
