"""Aynı Compose servislerinin iki deney betiği tarafından değiştirilmesini engelle."""
import errno
import os
import time
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path

LOCK = Path(__file__).resolve().parent / "report_results" / "runs" / ".experiment.lock"


def _claim(handle):
    if os.name == "nt":
        import msvcrt
        handle.seek(0)
        msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
    else:
        import fcntl
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)


@contextmanager
def exclusive_experiment(deadline=None, path=LOCK):
    """Dosya kapandığında veya süreç sonlandığında işletim sistemi kilidi bırakır."""
    path.parent.mkdir(exist_ok=True, parents=True)
    with path.open("a+b") as handle:
        if not handle.tell():
            handle.write(b"0")
            handle.flush()
        announced = False
        while True:
            try:
                _claim(handle)
                break
            except OSError as exc:
                if exc.errno not in (errno.EACCES, errno.EAGAIN, errno.EDEADLK):
                    raise
                if deadline is None:
                    raise RuntimeError("Başka bir deney aynı Docker servislerini kullanıyor.") from exc
                remaining = (deadline - datetime.now()).total_seconds()
                if remaining <= 0:
                    raise TimeoutError("Diğer deney tamamlanmadan süre doldu.") from exc
                if not announced:
                    print("Devam eden deneyin bitmesi bekleniyor.", flush=True)
                    announced = True
                time.sleep(min(remaining, 5))
        yield
