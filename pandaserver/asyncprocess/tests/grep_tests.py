# Description: Unit tests for the handler of the async grep requests. They run rg on log files
# written to a temporary directory, so they are skipped where rg is not installed
import datetime
import gzip
import json
import os
import shutil
import tempfile
import threading
import unittest
from types import SimpleNamespace
from typing import Any
from unittest import mock

from pandaserver.asyncprocess import log_files, processor
from pandaserver.config import daemon_config, panda_config
from pandaserver.taskbuffer.db_proxy_mods.async_request_module import (
    SERVICE_JEDI,
    SERVICE_SERVER,
)

# the lines of a log, a record of several lines among them
RECORDS = [
    "2026-10-08 00:00:01,001 adder: DEBUG start job=7353014619\n",
    "2026-10-08 00:00:02,001 adder: ERROR failed job=7353014619\n",
    "Traceback (most recent call last):\n",
    '  File "/opt/ddm.py", line 522, in f\n',
    "    raise X\n",
    "ValueError: boom\n",
    "2026-10-08 00:00:03,001 adder: DEBUG other\n",
    "2026-10-08 00:00:04,001 adder: DEBUG done job=7353014619\n",
]


def offset(first: int, lines: list[str] = RECORDS) -> int:
    """Where line first of the lines starts in their file."""
    return len("".join(lines[:first]))


def record(first: int, end: int, lines: list[str] = RECORDS, head: bool = True, cut: bool = False) -> dict[str, Any]:
    """A record of whole_records made of lines first to end - 1 of the lines."""
    return {"offset": offset(first, lines), "head": head, "lines": [line.removesuffix("\n") for line in lines[first:end]], "cut": cut}


class _GrepCase(unittest.TestCase):
    """Runs the grep handler on logs written to a temporary log directory."""

    def setUp(self) -> None:
        self.logdir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.logdir)
        patcher = mock.patch.object(panda_config, "logdir", self.logdir, create=True)
        patcher.start()
        self.addCleanup(patcher.stop)

    def _write(self, name: str, text: str) -> None:
        with open(os.path.join(self.logdir, name), "w") as f:
            f.write(text)

    def _grep(self, **params: Any) -> dict[str, Any]:
        """Run the handler on a request with these parameters, and give what it stored."""
        task_buffer = mock.MagicMock()
        row = {"request_id": "r1", "parameters": json.dumps(params)}
        processor._handle_grep(row, task_buffer, mock.MagicMock(), "host")
        args, kwargs = task_buffer.finish_async_result.call_args
        return {"status": args[2], **kwargs}


@unittest.skipUnless(shutil.which("rg"), "rg is not installed")
class TestHandleGrep(_GrepCase):
    def test_pattern_starting_with_a_dash_is_searched_for(self) -> None:
        # in the place of an argument of its own, rg would read it as --pre and run the command
        # on every file under the working directory
        self._write("panda-a.log", "2026-10-08 00:00:01 opts --pre=true\n2026-10-08 00:00:02 other\n")
        out = self._grep(pattern="--pre=true", log_filename="panda-a.log")
        self.assertEqual(out["status"], "done")
        self.assertEqual(out["result"], "2026-10-08 00:00:01 opts --pre=true\n")

    def test_pattern_means_the_same_in_a_gz_file(self) -> None:
        # "+" repeats in rg; zgrep read it as a plain character in its basic regular expressions
        text = "2026-10-08 00:00:01 aaab\n2026-10-08 00:00:02 a+b\n"
        self._write("panda-a.log", text)
        with gzip.open(os.path.join(self.logdir, "panda-a.log-20261008.gz"), "wt") as f:
            f.write(text)
        for name in ("panda-a.log", "panda-a.log-20261008.gz"):
            out = self._grep(pattern="a+b", log_filename=name)
            self.assertEqual(out["result"], "2026-10-08 00:00:01 aaab\n", name)

    def test_gz_being_compressed(self) -> None:
        # logrotate removes the file it compresses once the .gz is complete
        self._write("panda-a.log-20261014", "".join(RECORDS))
        with gzip.open(os.path.join(self.logdir, "panda-a.log-20261014.gz"), "wt") as f:
            f.write("".join(RECORDS[:2]))
        out = self._grep(pattern="done", log_filename="panda-a.log-20261014.gz")
        self.assertEqual(out["status"], "failed")
        self.assertTrue(out["error_msg"].endswith(": Being compressed"), out["error_msg"])
        # the processor does not try again, as a compression takes longer than its attempts
        self.assertFalse(out["retriable"])
        os.remove(os.path.join(self.logdir, "panda-a.log-20261014"))
        self.assertEqual(self._grep(pattern="start", log_filename="panda-a.log-20261014.gz")["status"], "done")

    def test_fixed_strings(self) -> None:
        # any of the strings matches, each as it is: "." and "+" are no wildcards here
        lines = [
            "2026-10-08 00:00:01 getJobs < SITE 2026-10-08T00:00:01 > start\n",
            "2026-10-08 00:00:02 a.b+c/d\n",
            "2026-10-08 00:00:03 axbbc/d\n",
            "2026-10-08 00:00:04 --pre=true\n",
        ]
        self._write("panda-a.log", "".join(lines))
        out = self._grep(fixed_strings=["getJobs < SITE 2026-10-08T00:00:01 >", "a.b+c/d", "--pre=true"], log_filename="panda-a.log")
        self.assertEqual(out["result"], lines[0] + lines[1] + lines[3])

    def test_matching_lines_alone(self) -> None:
        self._write("panda-a.log", "".join(RECORDS))
        out = self._grep(pattern="7353014619", log_filename="panda-a.log")
        self.assertEqual(out["result"], RECORDS[0] + RECORDS[1] + RECORDS[7])
        self.assertEqual((out["return_code"], out["truncated"]), (0, False))

    def test_whole_records(self) -> None:
        # each matching line comes with the lines of its record after it, up to the next stamp
        self._write("panda-a.log", "".join(RECORDS))
        with gzip.open(os.path.join(self.logdir, "panda-a.log-20261008.gz"), "wt") as f:
            f.write("".join(RECORDS))
        for name in ("panda-a.log", "panda-a.log-20261008.gz"):
            out = self._grep(pattern="7353014619", log_filename=name, whole_records=True)
            self.assertEqual(json.loads(out["result"]), {"records": [record(0, 1), record(1, 6), record(7, 8)], "window": None}, name)
            self.assertEqual((out["return_code"], out["truncated"]), (0, False), name)

    def test_whole_records_matching_within_a_record(self) -> None:
        # a match in the traceback of a kept record adds no line twice, and a match in the
        # traceback of a record that does not match brings the lines after it, without a head
        self._write("panda-a.log", "".join(RECORDS))
        out = self._grep(pattern="ddm.py|ERROR failed", log_filename="panda-a.log", whole_records=True)
        self.assertEqual(json.loads(out["result"])["records"], [record(1, 6)])
        out = self._grep(pattern="raise X", log_filename="panda-a.log", whole_records=True)
        self.assertEqual(json.loads(out["result"])["records"], [record(4, 6, head=False)])

    def test_whole_records_part_after_a_record(self) -> None:
        # a part of a record that does not match, right after one that does, stays apart from it
        lines = [
            "2026-10-08 00:00:01,001 adder: DEBUG start job=1\n",
            "2026-10-08 00:00:02,001 adder: ERROR failed\n",
            "Traceback (most recent call last):\n",
            "  File x, in f(job=1)\n",
            "ValueError: boom\n",
            "2026-10-08 00:00:03,001 adder: DEBUG other\n",
        ]
        self._write("panda-a.log", "".join(lines))
        out = self._grep(pattern="job=1", log_filename="panda-a.log", whole_records=True)
        self.assertEqual(
            json.loads(out["result"])["records"],
            [record(0, 1, lines), record(3, 5, lines, head=False)],
        )

    def test_whole_records_cut(self) -> None:
        # a record longer than the most lines taken after its match is cut, and says so
        self._write("panda-a.log", "".join(RECORDS))
        with mock.patch.object(processor, "_MAX_CONTINUATION_LINES", 2):
            out = self._grep(pattern="ERROR failed", log_filename="panda-a.log", whole_records=True)
            self.assertEqual(json.loads(out["result"])["records"], [record(1, 4, cut=True)])
            self.assertTrue(out["truncated"])
        # a record of exactly as many lines as are taken is whole
        with mock.patch.object(processor, "_MAX_CONTINUATION_LINES", 4):
            out = self._grep(pattern="ERROR failed", log_filename="panda-a.log", whole_records=True)
            self.assertEqual(json.loads(out["result"])["records"], [record(1, 6)])
            self.assertFalse(out["truncated"])

    def test_whole_records_in_a_tail_window(self) -> None:
        # the window cuts the line of ddm.py, so it starts with the next line; offsets are
        # those in the file, and the window says from which stamp records were searched whole
        self._write("panda-a.log", "".join(RECORDS))
        tail_bytes = len("".join(RECORDS[3:])) - 5
        out = self._grep(pattern="raise X|ddm.py|7353014619", log_filename="panda-a.log", whole_records=True, tail_bytes=tail_bytes)
        self.assertEqual(
            json.loads(out["result"]),
            {
                "records": [record(4, 6, head=False), record(7, 8)],
                "window": {"offset": offset(4), "first_stamp": "2026-10-08 00:00:03", "end": None, "end_stamp": None, "cut": False},
            },
        )

    def test_tail_window_starts_with_a_whole_line(self) -> None:
        self._write("panda-a.log", "".join(RECORDS))
        out = self._grep(pattern="ddm.py|raise X", log_filename="panda-a.log", tail_bytes=len("".join(RECORDS[3:])) - 5)
        self.assertEqual(out["result"], RECORDS[4])
        # a window that starts right after a line break takes the line there
        out = self._grep(pattern="ddm.py|raise X", log_filename="panda-a.log", tail_bytes=len("".join(RECORDS[3:])))
        self.assertEqual(out["result"], RECORDS[3] + RECORDS[4])

    def test_whole_records_result_size_cap(self) -> None:
        # records are kept while they fit, and the result stays valid JSON
        lines = [f"2026-10-08 00:00:01 line {i:06d}\n" for i in range(1000)]
        self._write("panda-a.log", "".join(lines))
        with mock.patch.object(processor, "_MAX_RESULT_BYTES", 3000):
            out = self._grep(pattern="line", log_filename="panda-a.log", whole_records=True)
        self.assertTrue(out["truncated"])
        self.assertLessEqual(len(out["result"]), 3000)
        records = json.loads(out["result"])["records"]
        self.assertEqual(records, [record(i, i + 1, lines) for i in range(len(records))])

    def test_result_size_cap(self) -> None:
        # the matcher is stopped once no more lines fit; the kept lines are whole, and the
        # return code still says that lines matched
        lines = [f"2026-10-08 00:00:01 line {i:06d}\n" for i in range(10000)]
        self._write("panda-a.log", "".join(lines))
        with mock.patch.object(processor, "_MAX_RESULT_BYTES", 1000):
            out = self._grep(pattern="line", log_filename="panda-a.log")
        self.assertTrue(out["truncated"])
        self.assertEqual(out["return_code"], 0)
        self.assertEqual(out["result"], "".join(lines[: 1000 // len(lines[0])]))

    def test_max_matches(self) -> None:
        self._write("panda-a.log", "".join(RECORDS))
        out = self._grep(pattern="7353014619", log_filename="panda-a.log", max_matches=2)
        self.assertEqual(out["result"], RECORDS[0] + RECORDS[1])
        self.assertTrue(out["truncated"])

    def test_no_match(self) -> None:
        self._write("panda-a.log", "".join(RECORDS))
        out = self._grep(pattern="nothing", log_filename="panda-a.log")
        self.assertEqual((out["status"], out["result"], out["return_code"], out["truncated"]), ("done", "", 1, False))
        out = self._grep(pattern="nothing", log_filename="panda-a.log", whole_records=True)
        self.assertEqual(json.loads(out["result"]), {"records": [], "window": None})
        self.assertEqual((out["return_code"], out["truncated"]), (1, False))

    def test_timeout(self) -> None:
        self._write("panda-a.log", "".join(RECORDS))
        with (
            mock.patch.object(processor, "_bounded_matcher", return_value=["sleep", "10"]),
            mock.patch.object(processor, "_SUBPROCESS_TIMEOUT", 0.2),
        ):
            out = self._grep(pattern="x", log_filename="panda-a.log")
        self.assertEqual((out["status"], out["error_msg"]), ("failed", "timeout"))


# when the records of a timed log start, one a second
LOG_START = datetime.datetime(2026, 11, 2, 10, 0, 0)

# the lines of a traceback, long enough that no time stamp is found from a point within it
LONG_TRACEBACK = ["Traceback (most recent call last):\n"] + [f'  File "/opt/frame{i:02d}.py", line {i}, in f\n' for i in range(12)] + ["ValueError: boom\n"]


def at(second: float) -> str:
    """The time that many seconds after LOG_START, as submit_grep_request stores it."""
    return (LOG_START + datetime.timedelta(seconds=second)).isoformat(sep=" ")


def timed_log(order: list[int] | None = None, tracebacks: dict[int, list[str]] | None = None) -> list[str]:
    """
    The lines of a log of a record a second, "record N" stamped N seconds after LOG_START.

    Args:
        order: the seconds of the records in the order of the file, 0 to 599 by default
        tracebacks: the lines that follow the first line of the record of a second
    """
    lines: list[str] = []
    for second in range(600) if order is None else order:
        lines.append(f"{LOG_START + datetime.timedelta(seconds=second):%Y-%m-%d %H:%M:%S},000 adder: DEBUG record {second:03d}\n")
        lines += (tracebacks or {}).get(second, [])
    return lines


@unittest.skipUnless(shutil.which("rg"), "rg is not installed")
class TestTimeWindow(_GrepCase):
    """A grep of a plain file over the bytes of a time window, found by bisecting the file on its time stamps."""

    def setUp(self) -> None:
        super().setUp()
        # a file of a few tens of kilobytes then takes several steps to bisect, and a few
        # seconds of slack keep the window narrow there
        for name, value in (("_WINDOW_STAMP_SCAN_BYTES", 200), ("_WINDOW_SLACK", datetime.timedelta(seconds=2))):
            patcher = mock.patch.object(processor, name, value)
            patcher.start()
            self.addCleanup(patcher.stop)

    def _assert_window(self, out: dict[str, Any], lines: list[str], since: int | None, until: int | None) -> list[int]:
        """
        Check what a grep for "record" over a time window of a timed log gave.

        Every record from where the window starts to where it ends comes whole, the
        window starts and ends at records stamped beyond the slack, and every record
        stamped within it is among them.

        Returns:
            the seconds of the records given, in the order of the file
        """
        self.assertEqual(out["status"], "done")
        self.assertFalse(out["truncated"])
        result = json.loads(out["result"])
        window = result["window"]
        starts = [i for i, line in enumerate(lines) if processor._RECORD_START.match(line)]
        by_offset = {offset(i, lines): n for n, i in enumerate(starts)}
        given = [by_offset[r["offset"]] for r in result["records"]]
        self.assertEqual(given, list(range(given[0], given[-1] + 1)), "the records from the start of the window to its end")
        ends = starts[1:] + [len(lines)]
        self.assertEqual(result["records"], [record(starts[n], ends[n], lines) for n in given])
        first = starts[given[0]]
        self.assertEqual((window["offset"], window["first_stamp"]), (offset(first, lines), lines[first][:19]))
        if given[-1] + 1 < len(starts):
            after = starts[given[-1] + 1]
            self.assertEqual((window["end"], window["end_stamp"]), (offset(after, lines), lines[after][:19]))
        else:
            self.assertEqual((window["end"], window["end_stamp"]), (None, None))
        self.assertFalse(window["cut"])
        seconds = [int(lines[starts[n]].split()[-1]) for n in given]
        if since is not None and window["offset"] > 0:
            self.assertLess(lines[first][:19], at(since - 2)[:19])
        if until is not None and window["end"] is not None:
            self.assertGreaterEqual(window["end_stamp"], at(until + 2)[:19])
        self.assertLessEqual(set(range(since or 0, 600 if until is None else until)), set(seconds))
        return seconds

    def test_window(self) -> None:
        lines = timed_log()
        self._write("panda-a.log", "".join(lines))
        out = self._grep(pattern="record", log_filename="panda-a.log", whole_records=True, since=at(300), until=at(310))
        seconds = self._assert_window(out, lines, 300, 310)
        # and not much more than the window and its slack
        self.assertLess(len(seconds), 40)

    def test_window_with_tracebacks(self) -> None:
        # the window ends at a record, so that one with a traceback right before its end comes whole
        tracebacks = {second: RECORDS[2:6] for second in range(290, 330)}
        lines = timed_log(tracebacks=tracebacks)
        self._write("panda-a.log", "".join(lines))
        out = self._grep(pattern="record", log_filename="panda-a.log", whole_records=True, since=at(300), until=at(310))
        self._assert_window(out, lines, 300, 310)

    def test_records_out_of_order(self) -> None:
        # a record written after one stamped up to the slack before it is still searched,
        # at either end of the window
        order = list(range(600))
        order[299], order[300] = 300, 299
        order[309], order[310] = 310, 309
        lines = timed_log(order)
        self._write("panda-a.log", "".join(lines))
        out = self._grep(pattern="record", log_filename="panda-a.log", whole_records=True, since=at(300), until=at(310))
        self._assert_window(out, lines, 300, 310)

    def test_lines_without_stamps(self) -> None:
        # where no stamp is found from a point, the window widens rather than narrows
        tracebacks = {second: LONG_TRACEBACK for second in (296, 297, 303, 311, 312, 313)}
        lines = timed_log(tracebacks=tracebacks)
        self._write("panda-a.log", "".join(lines))
        out = self._grep(pattern="record", log_filename="panda-a.log", whole_records=True, since=at(300), until=at(310))
        self._assert_window(out, lines, 300, 310)

    def test_window_beyond_the_file(self) -> None:
        lines = timed_log()
        self._write("panda-a.log", "".join(lines))
        out = self._grep(pattern="record", log_filename="panda-a.log", whole_records=True, since=at(-3600), until=at(3600))
        self.assertEqual(self._assert_window(out, lines, None, None), list(range(600)))
        self.assertEqual(json.loads(out["result"])["window"]["offset"], 0)

    def test_open_ends(self) -> None:
        lines = timed_log()
        self._write("panda-a.log", "".join(lines))
        # without until the window runs to the end of the file, and without since it starts at its start
        seconds = self._assert_window(self._grep(pattern="record", log_filename="panda-a.log", whole_records=True, since=at(300)), lines, 300, None)
        self.assertEqual(seconds[-1], 599)
        seconds = self._assert_window(self._grep(pattern="record", log_filename="panda-a.log", whole_records=True, until=at(310)), lines, None, 310)
        self.assertEqual(seconds[0], 0)

    def test_window_cut(self) -> None:
        # a window of more bytes than are searched is cut at a record, which says so, and the
        # result is not truncated for it
        lines = timed_log()
        self._write("panda-a.log", "".join(lines))
        with mock.patch.object(processor, "_MAX_WINDOW_BYTES", 1000):
            out = self._grep(pattern="record", log_filename="panda-a.log", whole_records=True, since=at(300), until=at(400))
        self.assertFalse(out["truncated"])
        result = json.loads(out["result"])
        window = result["window"]
        self.assertTrue(window["cut"])
        starts = {offset(i, lines): i for i in range(len(lines))}
        end = starts[window["end"]]
        self.assertEqual(window["end_stamp"], lines[end][:19])
        self.assertTrue(1000 <= window["end"] - window["offset"] < 1000 + len(lines[0]))
        first = starts[window["offset"]]
        self.assertEqual(result["records"], [record(i, i + 1, lines) for i in range(first, end)])

    def test_no_stamps(self) -> None:
        # a file without time stamps is searched from its start
        self._write("panda-a.log", "".join(f"line {i}\n" for i in range(600)))
        out = self._grep(pattern="line", log_filename="panda-a.log", whole_records=True, since=at(300), until=at(310))
        result = json.loads(out["result"])
        self.assertEqual(result["window"], {"offset": 0, "first_stamp": None, "end": None, "end_stamp": None, "cut": False})
        self.assertEqual(sum(len(r["lines"]) for r in result["records"]), 600)

    def _assert_no_reader(self) -> None:
        self.assertNotIn(processor._READER_THREAD_NAME, [thread.name for thread in threading.enumerate()])

    def test_reader_stops_with_the_matcher(self) -> None:
        # a window larger than a pipe holds, and a matcher that stops early, at max_matches, at
        # the result cap, or at the timeout: the thread passing the window ends with it
        self._write("panda-a.log", "".join(timed_log()) * 200)
        out = self._grep(pattern="record", log_filename="panda-a.log", whole_records=True, since=at(0), max_matches=1)
        self.assertEqual((out["status"], out["truncated"]), ("done", True))
        self._assert_no_reader()
        with mock.patch.object(processor, "_MAX_RESULT_BYTES", 3000):
            out = self._grep(pattern="record", log_filename="panda-a.log", whole_records=True, since=at(0))
        self.assertEqual((out["status"], out["truncated"]), ("done", True))
        self._assert_no_reader()
        with (
            mock.patch.object(processor, "_bounded_matcher", return_value=["sleep", "10"]),
            mock.patch.object(processor, "_SUBPROCESS_TIMEOUT", 0.2),
        ):
            out = self._grep(pattern="record", log_filename="panda-a.log", whole_records=True, since=at(0))
        self.assertEqual((out["status"], out["error_msg"]), ("failed", "timeout"))
        self._assert_no_reader()

    def test_read_error(self) -> None:
        # a window read only in part is not taken for one searched whole
        def fail(fd: int, start: int, end: int | None, sink: int, errors: list[Exception]) -> None:
            os.close(sink)
            errors.append(OSError(5, "Input/output error"))

        self._write("panda-a.log", "".join(timed_log()))
        with mock.patch.object(processor, "_feed", fail):
            out = self._grep(pattern="record", log_filename="panda-a.log", whole_records=True, since=at(300), until=at(310))
        self.assertEqual(out["status"], "failed")
        self.assertIn("Input/output error", out["error_msg"])
        self._assert_no_reader()


class TestFeed(unittest.TestCase):
    """The thread that passes a window of a file to the matcher."""

    def _feed(self, data: bytes, start: int, end: int | None) -> tuple[bytes, list[Exception]]:
        """Pass a window of a file holding data through a pipe, and give what came out and the failures kept."""
        with tempfile.TemporaryFile() as f:
            f.write(data)
            f.flush()
            source, sink = os.pipe()
            errors: list[Exception] = []
            reader = threading.Thread(target=processor._feed, args=(f.fileno(), start, end, sink, errors))
            reader.start()
            with open(source, "rb") as out:
                passed = out.read()
            reader.join()
        return passed, errors

    def test_window(self) -> None:
        # windows starting and ending off the bounds of the maps, over several maps, are
        # passed byte for byte, up to their end or to the end of the file
        data = bytes(range(256)) * 400
        with mock.patch.object(processor, "_READ_CHUNK_BYTES", 10000):
            for start, end in ((0, None), (12345, None), (12345, 87654), (4096, 8192), (len(data) - 1, None), (len(data), None)):
                with self.subTest(start=start, end=end):
                    self.assertEqual(self._feed(data, start, end), (data[start:end], []))

    def test_matcher_gone(self) -> None:
        # a matcher that has stopped ends the thread, which is no failure
        with tempfile.TemporaryFile() as f:
            f.write(b"x" * (1 << 20))
            f.flush()
            source, sink = os.pipe()
            os.close(source)
            errors: list[Exception] = []
            processor._feed(f.fileno(), 0, None, sink, errors)
        self.assertEqual(errors, [])


class TestHandleLogList(unittest.TestCase):
    def setUp(self) -> None:
        self.logdir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.logdir)
        patcher = mock.patch.object(panda_config, "logdir", self.logdir, create=True)
        patcher.start()
        self.addCleanup(patcher.stop)

    def _list(self, parameters: dict[str, Any] | None = None) -> dict[str, Any]:
        """Run the handler, and give what it stored."""
        task_buffer = mock.MagicMock()
        processor._handle_log_list({"request_id": "r1", "parameters": json.dumps(parameters or {})}, task_buffer, mock.MagicMock(), "host")
        args, kwargs = task_buffer.finish_async_result.call_args
        return {"status": args[2], **kwargs}

    def test_list(self) -> None:
        # the files a grep may read, rotated or not, and nothing else
        for name, text in (("panda-a.log", "xx"), ("panda-a.log-20261012", "x"), ("panda-a.log-20261008.gz", ""), ("httpd.log", "x")):
            path = os.path.join(self.logdir, name)
            with open(path, "w") as f:
                f.write(text)
            # 2026-10-12 23:59:59 UTC
            os.utime(path, (1791849599, 1791849599))
        os.mkdir(os.path.join(self.logdir, "panda-dir"))
        out = self._list()
        self.assertEqual((out["status"], out["truncated"]), ("done", False))
        self.assertEqual(
            json.loads(out["result"]),
            [
                {"name": "panda-a.log", "size": 2, "mtime": "2026-10-12 23:59:59"},
                {"name": "panda-a.log-20261008.gz", "size": 0, "mtime": "2026-10-12 23:59:59"},
                {"name": "panda-a.log-20261012", "size": 1, "mtime": "2026-10-12 23:59:59"},
            ],
        )

    def test_log_names(self) -> None:
        # the files of the logs named and those rotated from them, and no log whose name only starts the same
        names = (
            "panda-a.log",
            "panda-a.log-20261012",
            "panda-a.log-20261008.gz",
            "panda-ab.log",
            "panda-ab.log-20261012.gz",
            "panda-b.log",
            "panda-b.log-20261012.gz",
        )
        for name in names:
            open(os.path.join(self.logdir, name), "w").close()
        out = self._list({"requester": "alice", "access": "owner", "log_names": ["panda-a.log", "panda-b.log-20261012.gz", "panda-missing.log"]})
        self.assertEqual((out["status"], out["truncated"]), ("done", False))
        self.assertEqual(
            [file["name"] for file in json.loads(out["result"])],
            ["panda-a.log", "panda-a.log-20261008.gz", "panda-a.log-20261012", "panda-b.log-20261012.gz"],
        )

    def test_gz_being_compressed(self) -> None:
        # the .gz is left out until the file it is compressed from is gone, which is listed
        for name in ("panda-a.log", "panda-a.log-20261013.gz", "panda-a.log-20261014", "panda-a.log-20261014.gz"):
            open(os.path.join(self.logdir, name), "w").close()
        listed = [file["name"] for file in json.loads(self._list()["result"])]
        self.assertEqual(listed, ["panda-a.log", "panda-a.log-20261013.gz", "panda-a.log-20261014"])
        # also for the log named
        listed = [file["name"] for file in json.loads(self._list({"log_names": ["panda-a.log"]})["result"])]
        self.assertEqual(listed, ["panda-a.log", "panda-a.log-20261013.gz", "panda-a.log-20261014"])
        # and the .gz named alone, for which the file being compressed is listed
        listed = [file["name"] for file in json.loads(self._list({"log_names": ["panda-a.log-20261014.gz"]})["result"])]
        self.assertEqual(listed, ["panda-a.log-20261014"])
        os.remove(os.path.join(self.logdir, "panda-a.log-20261014"))
        listed = [file["name"] for file in json.loads(self._list({"log_names": ["panda-a.log-20261014.gz"]})["result"])]
        self.assertEqual(listed, ["panda-a.log-20261014.gz"])

    def test_std_stream_logs(self) -> None:
        # the standard output and error of the processes, rotated or not, and no other file whose name starts with panda_
        names = (
            "panda_daemon_stdout.log",
            "panda_daemon_stdout.log-20261012.gz",
            "panda_jedi_stderr.log",
            "panda_server_access_log",
            "panda_server_access_log-20261012.gz",
            "panda_server_log_rotate.log",
            "panda_daemon.pid",
        )
        for name in names:
            open(os.path.join(self.logdir, name), "w").close()
        listed = [file["name"] for file in json.loads(self._list()["result"])]
        self.assertEqual(listed, ["panda_daemon_stdout.log", "panda_daemon_stdout.log-20261012.gz", "panda_jedi_stderr.log"])
        listed = [file["name"] for file in json.loads(self._list({"log_names": ["panda_daemon_stdout.log"]})["result"])]
        self.assertEqual(listed, ["panda_daemon_stdout.log", "panda_daemon_stdout.log-20261012.gz"])

    def test_log_names_cut_short(self) -> None:
        # the list of the logs named is cut as the whole list is
        for i in range(100):
            open(os.path.join(self.logdir, f"panda-a.log-{20260101 + i}.gz"), "w").close()
        open(os.path.join(self.logdir, "panda-0.log"), "w").close()
        with mock.patch.object(processor, "_MAX_RESULT_BYTES", 1000):
            out = self._list({"log_names": ["panda-a.log"]})
        self.assertTrue(out["truncated"])
        files = json.loads(out["result"])
        self.assertEqual([file["name"] for file in files], [f"panda-a.log-{20260101 + i}.gz" for i in range(len(files))])

    def test_list_cut_short(self) -> None:
        # files are listed while they fit, and the list stays valid JSON
        for i in range(100):
            open(os.path.join(self.logdir, f"panda-{i:03d}.log"), "w").close()
        with mock.patch.object(processor, "_MAX_RESULT_BYTES", 1000):
            out = self._list()
        self.assertTrue(out["truncated"])
        files = json.loads(out["result"])
        self.assertLessEqual(len(out["result"]), 1000)
        self.assertEqual([file["name"] for file in files], [f"panda-{i:03d}.log" for i in range(len(files))])

    def test_no_logdir(self) -> None:
        with mock.patch.object(panda_config, "logdir", os.path.join(self.logdir, "missing")):
            out = self._list()
        self.assertEqual(out["status"], "failed")


class TestIsLogFile(unittest.TestCase):
    def test_is_log_file(self) -> None:
        for name in (
            "panda-a.log",
            "panda-a.log-20261012.gz",
            "panda_daemon_stdout.log",
            "panda_daemon_stderr.log",
            "panda_daemon_stdout.log-20261114.gz",
            "panda_jedi_stdout.log",
            "panda_mcp_stderr.log-20261114",
        ):
            self.assertTrue(log_files.is_log_file(name), name)
        for name in (
            "httpd.log",
            "panda_server_access_log",
            "panda_server_access_log-20261114.gz",
            "panda_server_error_log",
            "panda_server_log_rotate.log",
            "panda_daemon.pid",
            "panda__stdout.log",
            "panda_daemon_stdout.logs",
            "panda_daemon_stdout.log\n",
            "panda_daemon_server_stdout.log",
        ):
            self.assertFalse(log_files.is_log_file(name), name)


class TestGrepInCycle(unittest.TestCase):
    """A grep starts only when the cycle has time left for its longest run."""

    DAEMON = {"module": "async_request_daemon", "period": 10, "timeout": 300}

    def test_cycle_seconds(self) -> None:
        with mock.patch.object(daemon_config, "find_daemon", return_value=self.DAEMON):
            # the timeout less the seconds a result is stored in
            self.assertEqual(processor._cycle_seconds(SERVICE_SERVER), 270)
            # nothing kills a cycle of JEDI's watchdog
            self.assertIsNone(processor._cycle_seconds(SERVICE_JEDI))
        with mock.patch.object(daemon_config, "find_daemon", return_value=None):
            self.assertIsNone(processor._cycle_seconds(SERVICE_SERVER))

    def test_fits_in_cycle(self) -> None:
        now = [1000.0]
        with mock.patch.object(processor, "time", SimpleNamespace(monotonic=lambda: now[0])):
            # 240 s from 30 s into a cycle of 270 s ends with it, a second later does not
            now[0] = 1030.0
            self.assertTrue(processor._fits_in_cycle("grep", 270, 1000.0))
            now[0] = 1031.0
            self.assertFalse(processor._fits_in_cycle("grep", 270, 1000.0))
            # a type that does not run long, a cycle nothing kills, and a cycle too short
            # for a grep at all start it as before
            self.assertTrue(processor._fits_in_cycle("log_list", 270, 1000.0))
            self.assertTrue(processor._fits_in_cycle("grep", None, 1000.0))
            self.assertTrue(processor._fits_in_cycle("grep", 30, 1000.0))

    def test_run_leaves_a_grep_for_the_next_cycle(self) -> None:
        # the first grep takes 100 s, so the second would start 100 s into a cycle of 270 s
        now = [1000.0]
        ran: list[str] = []

        def grep(row: dict[str, Any], tb: Any, tmp_logger: Any, result_machine: str) -> None:
            ran.append(row["request_id"])
            now[0] += 100

        task_buffer = mock.MagicMock()
        task_buffer.get_pending_requests_for_machine.return_value = [
            {"request_id": request_id, "request_type": "grep", "machine_name": None, "parameters": "{}"} for request_id in ("r1", "r2")
        ]
        task_buffer.claim_async_result.return_value = True
        with (
            mock.patch.object(processor, "time", SimpleNamespace(monotonic=lambda: now[0])),
            mock.patch.dict(processor.HANDLERS, {"grep": grep}),
            mock.patch.object(daemon_config, "find_daemon", return_value=self.DAEMON),
            # run sets the start of the cycle, on the fake clock, where db_read reads it
            mock.patch.object(processor, "_cycle_started_at", None),
        ):
            processor.run(SERVICE_SERVER, task_buffer)
        self.assertEqual(ran, ["r1"])
        # not claimed, so it stays pending
        self.assertEqual([c.args[0] for c in task_buffer.claim_async_result.call_args_list], ["r1"])

    def test_run_takes_a_grep_after_the_other_requests(self) -> None:
        # a db_read submitted after a grep still runs first, with the whole cycle before it,
        # rather than after the grep with what the grep left
        now = [1000.0]
        ran: list[tuple[str, float]] = []

        def handle(row: dict[str, Any], tb: Any, tmp_logger: Any, result_machine: str) -> None:
            ran.append((row["request_id"], now[0]))
            now[0] += 100

        task_buffer = mock.MagicMock()
        task_buffer.get_pending_requests_for_machine.return_value = [
            {"request_id": "r1", "request_type": "grep", "machine_name": None, "parameters": "{}"},
            {"request_id": "r2", "request_type": "db_read", "machine_name": "any", "parameters": "{}"},
            {"request_id": "r3", "request_type": "log_list", "machine_name": None, "parameters": "{}"},
        ]
        task_buffer.claim_async_result.return_value = True
        with (
            mock.patch.object(processor, "time", SimpleNamespace(monotonic=lambda: now[0])),
            mock.patch.dict(processor.HANDLERS, {"grep": handle, "db_read": handle, "log_list": handle}),
            mock.patch.object(daemon_config, "find_daemon", return_value=self.DAEMON),
            mock.patch.object(processor, "_cycle_started_at", None),
        ):
            processor.run(SERVICE_SERVER, task_buffer)
        # the others in the order they came, and then no grep, since 200 s of the cycle are gone
        self.assertEqual(ran, [("r2", 1000.0), ("r3", 1100.0)])


if __name__ == "__main__":
    unittest.main()
