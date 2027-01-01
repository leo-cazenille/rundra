from __future__ import annotations

import base64
import hashlib
import re
from collections.abc import Mapping
from typing import BinaryIO

from rundra.domain.models import Command
from rundra.ports import Transport

_NAME = re.compile(
    r"(?:[A-Za-z0-9_-]+|[0-9]+\[[0-9]+\](?:\.[A-Za-z0-9._-]+)?(?:_[0-9]+)?)"
    r"(?:\.lane-[A-Za-z0-9_-]+)?"
    r"(?:\.attempt-[0-9]+)?\.tsv(?:\.[A-Za-z0-9_-]+)?\Z"
)
_LIVE_LANE = re.compile(
    r"\.lane-[A-Za-z0-9_-]+(?:\.attempt-[0-9]+)?\.tsv(?:\.[A-Za-z0-9_-]+)?\Z"
)
_MAX_CACHE_BYTES = 64 * 1024**2

COMPACT_JOURNAL_SELECTION = """\
for native do
  legacy="$root/$native.tsv"
  if [ -f "$legacy" ]; then emit "$legacy"; continue; fi
  published=' '
  for path in "$root/$native".attempt-*.tsv; do
    [ -f "$path" ] || continue
    attempt=${path##*.attempt-}
    attempt=${attempt%.tsv}
    case "$attempt" in ''|*[!0-9]*) continue ;; esac
    emit "$path"
    published="$published$attempt "
  done
  # OpenPBS passes PBS_JOBID as the renderer's job ID and then appends
  # PBS_ARRAY_INDEX. The published journal uses just PBS_JOBID.
  lane="$root/$native"
  case "$native" in
    *'['*']'*)
      index=${native#*'['}
      index=${index%%']'*}
      case "$index" in ''|*[!0-9]*) ;; *) lane="${lane}_$index" ;; esac
      ;;
  esac
  for path in "$lane".lane-*.tsv "$lane".lane-*.tsv.*; do
    [ -f "$path" ] || continue
    case "${path##*/}" in
      # This attempt's PID-suffixed file is a shard index. A row is
      # written there before the authoritative FINISH is appended.
      *.lane-*.attempt-*.tsv.*) continue ;;
      *.lane-*.attempt-*.tsv*)
        attempt=${path##*.attempt-}
        attempt=${attempt%%.*}
        case "$published" in *" $attempt "*) continue ;; esac
        ;;
    esac
    emit "$path" live
  done
done
"""

_READ_DELTAS = (
    """\
set -eu
for utility in stat head sha256sum awk base64 dd; do
  command -v "$utility" >/dev/null || exit 66
done
root=$1
previous=$2
shift 2
emit() {
  path=$1
  name=${path##*/}
  # Keep the observed inode open across atomic file publication.
  exec 3<"$path"
  file=/proc/self/fd/3
  size=$(stat -L -c %s -- "$file")
  old=$(printf '%s\\n' "$previous" | awk -F '\\t' -v name="$name" '$1 == name {print $2 " " $3; exit}')
  offset=0
  if [ -n "$old" ]; then
    old_size=${old%% *}
    old_digest=${old#* }
    if [ "$old_size" -le "$size" ]; then
      observed=$(head -c "$old_size" -- "$file" | sha256sum)
      if [ "${observed%% *}" = "$old_digest" ]; then offset=$old_size; fi
    fi
  fi
  printf '%s\\t%s\\t%s\\t' "$name" "$offset" "$size"
  if [ -n "${budget:-}" ]; then
    length=$((size-offset))
    if [ "$size" -eq "$offset" ] && [ -n "$old" ]; then
      digest=$old_digest
    else
      digest=$(head -c "$size" -- "$file" | sha256sum)
      digest=${digest%% *}
    fi
    printf '%s:' "$digest"
    if [ "$length" -gt "$budget" ]; then
      if [ "$offset" -eq 0 ]; then
        suffix=$digest
      else
        suffix=$(dd if="$file" iflag=skip_bytes,count_bytes skip="$offset" count="$length" status=none | sha256sum)
      fi
      printf '%s:\\n' "${suffix%% *}"
      return 0
    fi
    budget=$((budget-length))
    printf ':'
  fi
  if [ "$size" -gt "$offset" ]; then
    dd if="$file" iflag=skip_bytes,count_bytes skip="$offset" count="$((size-offset))" status=none |
      base64 -w0
  fi
  printf '\\n'
}
"""
    + COMPACT_JOURNAL_SELECTION
)


def read_journal_delta(
    transport: Transport,
    root: str,
    references: tuple[str, ...],
    previous: Mapping[str, bytes],
) -> dict[str, bytes] | None:
    """Fetch append suffixes and return the current aggregate-or-lane view."""
    if any(type(content) is not bytes for content in previous.values()):
        return None
    known = "\n".join(
        f"{name}\t{len(content)}\t{hashlib.sha256(content).hexdigest()}"
        for name, content in previous.items()
        if _valid_name(name)
    )
    known = known or "-"
    # Keep one argv value below the usual OpenSSH/Linux argument limit.
    if len(known) > 64 * 1024:
        return None
    result = transport.run(
        Command(
            (
                "/bin/sh",
                "-c",
                _READ_DELTAS,
                "rundra-journal-delta",
                root,
                known,
                *references,
            )
        )
    )
    if result.exit_code == 255:
        raise ValueError(
            "Target transport command failed with exit code 255 while reading compact "
            "bundled Task journals; the Run was not cancelled and may still be active"
        )
    if result.exit_code != 0:
        return None
    snapshot: dict[str, bytes] = {}
    total = 0
    try:
        for line in result.stdout.splitlines():
            name, offset_text, size_text, encoded = line.split("\t")
            if name in snapshot or not _valid_name(name):
                return None
            offset, size = int(offset_text), int(size_text)
            total += size
            if not 0 <= offset <= size or total > _MAX_CACHE_BYTES:
                return None
            prefix = previous.get(name, b"") if offset else b""
            suffix = base64.b64decode(encoded, validate=True)
            if len(prefix) != offset or len(suffix) != size - offset:
                return None
            snapshot[name] = prefix + suffix
    except ValueError:
        return None
    return snapshot


def _valid_name(name: str) -> bool:
    return _NAME.fullmatch(name) is not None


def is_live_lane_journal(name: str) -> bool:
    """Whether an unterminated tail might be an in-flight lane append."""
    return _LIVE_LANE.search(name) is not None


_BLOCK_BYTES = 2 * 1024**2
_RANGE = """dd if="$1" iflag=skip_bytes,count_bytes skip="$2" count="$3" status=none | base64 -w0"""


class JournalUnavailable(ValueError):
    """Retryable failure while obtaining one consistent journal snapshot."""


def _read_range(
    transport: Transport,
    path: str,
    start: int,
    size: int,
    expected: str,
    spool: BinaryIO,
) -> None:
    digest = hashlib.sha256()
    while start < size:
        length = min(size - start, _BLOCK_BYTES)
        result = transport.run(
            Command(
                (
                    "/bin/sh",
                    "-c",
                    _RANGE,
                    "rundra-journal-range",
                    path,
                    str(start),
                    str(length),
                )
            )
        )
        if result.exit_code:
            raise JournalUnavailable(
                f"Journal range read failed with exit code {result.exit_code}"
            )
        data = base64.b64decode(result.stdout, validate=True)
        if len(data) != length:
            raise JournalUnavailable("Journal was truncated while reading")
        spool.write(data)
        digest.update(data)
        start += length
    if digest.hexdigest() != expected:
        raise JournalUnavailable("Journal was replaced while reading")


def read_poll_delta(
    transport: Transport,
    root: str,
    references: tuple[str, ...],
    previous: Mapping[str, tuple[int, str]],
    spool: BinaryIO,
) -> tuple[dict[str, tuple[int, str]], bool] | None:
    """Write verified suffixes in header order. Never mix old lanes and aggregates."""
    known = "\n".join(
        f"{name}\t{size}\t{digest}"
        for name, (size, digest) in previous.items()
        if _valid_name(name) and size >= 0 and re.fullmatch("[0-9a-f]{64}", digest)
    )
    if len(known) > 64 * 1024:
        known = ""
    result = transport.run(
        Command(
            (
                "/bin/sh",
                "-c",
                f"budget={_BLOCK_BYTES}\n" + _READ_DELTAS,
                "rundra-journal-delta",
                root,
                known or "-",
                *references,
            )
        )
    )
    if result.exit_code == 66:
        return None
    if result.exit_code:
        raise JournalUnavailable(
            f"Target transport command failed with exit code {result.exit_code} while reading compact bundled Task journals; the Run was not cancelled and may still be active"
        )
    heads: dict[str, tuple[int, str]] = {}
    parts: dict[str, tuple[int, str, str]] = {}
    reset = not previous
    for line in result.stdout.splitlines():
        name, raw_offset, raw_size, payload = line.split("\t")
        if not _valid_name(name) or name in heads:
            raise ValueError("Invalid compact journal name")
        digest, remote, inline = payload.split(":", 2)
        offset, size = int(raw_offset), int(raw_size)
        old_size, old_digest = previous.get(name, (0, ""))
        if (
            not 0 <= offset <= size
            or (offset and offset != old_size)
            or not re.fullmatch("[0-9a-f]{64}", digest)
            or (offset and offset == size and digest != old_digest)
            or (remote and (inline or not re.fullmatch("[0-9a-f]{64}", remote)))
        ):
            raise ValueError("Invalid compact journal cursor")
        reset |= offset != old_size
        heads[name] = (size, digest)
        parts[name] = (offset, remote, inline)
    reset |= not previous.keys() <= heads.keys()
    if reset and any(offset for offset, _, _ in parts.values()):
        fresh = read_poll_delta(transport, root, references, {}, spool)
        return fresh
    for name, (offset, remote, inline) in parts.items():
        size, digest = heads[name]
        if remote:
            _read_range(transport, f"{root}/{name}", offset, size, remote, spool)
        else:
            data = base64.b64decode(inline, validate=True)
            if len(data) != size - offset or (
                not offset and hashlib.sha256(data).hexdigest() != digest
            ):
                raise JournalUnavailable("Journal changed while reading")
            spool.write(data)
        if size > offset:
            spool.seek(-1, 1)
            if spool.read(1) != b"\n":
                # A non-delimited final record must be read again before appending.
                heads[name] = (size, "")
    return heads, reset
