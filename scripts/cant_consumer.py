"""Static-only consumer for test-sdk-types.sh. Never execute this file."""

from typing import Literal, assert_type

import cant
from cant import (
    FileRead, GrepMatch, JobId, SessionId, SessionStatus,
    files, inputs, jobs, results, sessions, system,
)

page = files.read('demo.txt', limit=8)
assert_type(page, FileRead)
assert_type(page.text, str)
assert_type(page.next_offset, int | None)
if page.next_offset is not None:
    files.read('demo.txt', offset=page.next_offset)

grep = files.grep('example', path='src')
assert_type(grep.matches, list[GrepMatch])
assert_type(grep.limit_reached, bool)
for match in grep.matches:
    assert_type(match.line, int)
    assert_type(match.text, str)

assert_type(SessionStatus.RUNNING, Literal['running'])
for session in sessions.list().sessions:
    if session.status == SessionStatus.RUNNING:
        assert_type(session.id, SessionId)
        assert_type(session.status, Literal['running'])

job = jobs.start(['demo', 'build'], notify='off')
assert_type(job.id, JobId)
assert_type(jobs.status(job.id).id, JobId)
assert_type(jobs.output(job.id).id, JobId)
process = system.run(['demo', 'check'], cwd='/workspace/demo')
assert_type(process.stdout, str)
assert_type(process.ok, bool)
assert_type(inputs['example'], str)
assert_type(results.get(1), object)
assert_type(results.last(), object)

# Negative tests: --warn-unused-ignores fails if an invalid call becomes valid.
files.read('demo.txt', 8)  # type: ignore[misc]
files.read('demo.txt', offset=None)  # type: ignore[arg-type]
page.text = 'other'  # type: ignore[misc]
page.nextOffset  # type: ignore[attr-defined]
grep.matches[0].line.upper()  # type: ignore[attr-defined]
jobs.status(sessions.list().sessions[0].id)  # type: ignore[arg-type]
jobs.output('not-a-job-id')  # type: ignore[arg-type]
jobs.start(['demo'], notify='always')  # type: ignore[arg-type]
system.run('demo check')  # type: ignore[arg-type]
jobs.start(('demo', 'build'))  # type: ignore[arg-type]
SessionStatus.UNKNOWN  # type: ignore[attr-defined]

# Retired flat exports must not be available as attributes or imports.
cant.files_read('example.txt')  # type: ignore[attr-defined]
from cant import input_text  # type: ignore[attr-defined]
from cant import last_result  # type: ignore[attr-defined]
