#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.15"
# ///
# Copyright (C) 2026 Julian Valentin
#
# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at https://mozilla.org/MPL/2.0/.
"""Synchronize common parts of configuration files.

The script clones the given Git repository into a temporary directory and synchronizes the parts of the given files that
are enclosed by the ``BEGIN_SYNC_CONFIG`` and ``END_SYNC_CONFIG`` markers with the corresponding upstream files in the
repository. Only the parts between the markers are stored in the repository; everything outside the markers is left
untouched. If no markers are present in a file, the whole file is synchronized.

Local files are mapped to upstream files (and vice versa) via their path relative to the home directory (the ``HOME``
environment variable, or ``Path.home()`` if that variable is not set).

Each computer maintains its own branch in the repository, named after the computer. The ``main`` branch contains the
merged state of all computers.

There are two directions:

- ``push`` copies the configuration parts of the local files to the upstream files on the computer branch, commits the
  changes, and merges the computer branch into ``main``.
- ``pull`` merges ``main`` into the computer branch, merges the computer branch into ``main`` (which should be a
  fast-forward merge), and copies the configuration parts of the upstream files to the local files.

The files to synchronize are the union of the local files at or below the given paths (if paths are given), the files
of the state of the last sync (the computer branch), and the files in the ``main`` branch. If paths are given, this
union is restricted to files at or below the given paths, so that only the given paths are synchronized. The branch
file sets ensure that files that were deleted locally or in the repository since the last sync are still considered,
while the local file set includes files that were created locally but are not yet known to the repository.

If a merge results in conflicts and ``--force`` is not given, the user is asked to resolve the conflicts in the
temporary checkout. With ``--force``, conflicts are resolved in favor of the local files when pushing and in favor of
``main`` when pulling. After a successful operation, both ``main`` and the computer branch are pushed to the remote
repository.
"""

import re
import shlex
from argparse import ArgumentParser, BooleanOptionalAction, Namespace, RawDescriptionHelpFormatter
from dataclasses import dataclass
from difflib import unified_diff
from enum import StrEnum, auto
from logging import INFO, basicConfig, getLogger
from os import environ
from pathlib import Path
from socket import gethostname
from subprocess import CompletedProcess, run
from tempfile import TemporaryDirectory
from typing import Final, cast
lazy from collections.abc import Sequence

MAIN_BRANCH: Final[str] = "main"
"""Name of the main branch in the Git repository."""
REMOTE: Final[str] = "origin"
"""Name of the remote in the Git repository."""

WHOLE_FILE_REGEX: Final[re.Pattern[str]] = re.compile(r"\A(?P<config>.*)\z", re.DOTALL)
"""Regular expression for matching the whole file if there are no markers."""
PART_REGEX: Final[re.Pattern[str]] = re.compile(
    r"(?:^[^\n]*BEGIN_SYNC_CONFIG[^\n]*\n)"
    r"(?P<config>(?:.*?\n)?)"
    r"(?:[^\n]*END_SYNC_CONFIG[^\n]*(?:\n|$))",
    re.DOTALL | re.MULTILINE,
)
"""Regular expression for matching configuration parts to be synchronized."""

_logger = getLogger(__name__)


class Direction(StrEnum):
    """Direction in which the configuration parts are synchronized."""

    PUSH = auto()
    """Copy the configuration parts of the local files to the upstream files."""
    PULL = auto()
    """Copy the configuration parts of the upstream files to the local files."""


class FileAction(StrEnum):
    """Action to perform on a file."""

    DELETE = auto()
    """Delete the file."""
    WRITE = auto()
    """Write the new text of the file, creating the file and its parent directories if necessary."""


class GitError(Exception):
    """Exception that occurs when a Git call errors."""

    def __init__(self, message: str, subprocess: CompletedProcess[str]) -> None:
        """Initialize the error.

        :param message: Error message.
        :param subprocess: Completed subprocess.
        """
        super().__init__(f"Git failed: {message}")
        self.add_note(f"exit code:\n{subprocess.returncode}")
        self.add_note(f"stdout:\n{subprocess.stdout}")
        self.add_note(f"stderr:\n{subprocess.stderr}")


@dataclass
class FileUpdate:
    """Update of a file to be applied."""

    path: Path
    """Path of the file to update."""
    local: bool
    """Whether the file is a local file."""
    action: FileAction = FileAction.WRITE
    """Action to perform on the file."""
    text: str = ""
    """New text of the file. Ignored if :attr:`action` is :attr:`FileAction.DELETE`."""
    relative_to: Path | None = None
    """Directory to display the path relative to in log messages, or ``None`` to display the full path."""

    @property
    def display_local(self) -> str:
        """Display name of the side the file is on."""
        return "local" if self.local else "remote"

    @property
    def display_path(self) -> str:
        """Path of the file to display in log messages."""
        return (self.path.relative_to(self.relative_to) if self.relative_to else self.path).as_posix()

    def describe_change(self, *, prospective: bool) -> str:
        """Describe the change to be applied to the file.

        :param prospective: Whether to describe that the file would be changed instead of that it is changed.
        :return: Change description.
        """
        verb = "delete" if self.action == FileAction.DELETE else "create" if not self.path.is_file() else "update"
        return f"would {verb}" if prospective else verb


@dataclass
class LocalFile:
    """Local file, possibly deleted, with its configuration part."""

    path: Path
    """Path of the local file."""
    text: str = ""
    """Text of the local file. Empty if the file does not exist."""
    match: re.Match[str] | None = None
    """Match object of the configuration part of the local file, or ``None`` if the file does not exist."""

    @classmethod
    def read(cls, path: Path) -> LocalFile:
        """Read the given local file, tolerating that it does not exist.

        :param path: Path of the local file.
        :return: The local file.
        """
        if not path.is_file():
            return cls(path)
        text = path.read_text()
        return cls(path, text, PART_REGEX.search(text) or cast("re.Match[str]", WHOLE_FILE_REGEX.search(text)))


def main(string_arguments: Sequence[str] | None = None) -> None:
    """Run main function.

    :param string_arguments: Command line arguments as a list of strings. If ``None``, arguments will be taken from the
        command line.
    """
    arguments = parse_arguments(string_arguments)
    basicConfig(level=INFO, format="[%(levelname)s] %(message)s")
    computer_branch = get_computer_branch()
    with TemporaryDirectory() as tmp_dir_str:
        repository_dir = Path(tmp_dir_str) / "repo"
        clone_repository(arguments.remote_url, repository_dir)
        if arguments.direction == Direction.PUSH:
            push(
                repository_dir,
                arguments.paths,
                computer_branch,
                arguments.message,
                dry_run=arguments.dry_run,
                force=arguments.force,
                interactive=arguments.interactive,
            )
        else:
            pull(
                repository_dir,
                arguments.paths,
                computer_branch,
                dry_run=arguments.dry_run,
                force=arguments.force,
                interactive=arguments.interactive,
            )


def parse_arguments(string_arguments: Sequence[str] | None = None) -> Namespace:
    """Parse program arguments.

    :param string_arguments: String arguments to parse. If ``None``, ``sys.argv[1:]`` is used.
    :return: Parsed arguments.
    """
    parser = ArgumentParser(description=__doc__, formatter_class=RawDescriptionHelpFormatter)
    parser.add_argument(
        "-f",
        "--force",
        action=BooleanOptionalAction,
        help=(
            "resolve merge conflicts in favor of the local files when pushing and in favor of the main branch when "
            "pulling, without asking for confirmation (default: %(default)s)"
        ),
    )
    parser.add_argument(
        "-i",
        "--interactive",
        action=BooleanOptionalAction,
        help="ask before making changes (default: %(default)s)",
    )
    parser.add_argument(
        "-m",
        "--message",
        default="Synchronize configuration files",
        help="commit message to use when pushing changed files (default: %(default)s)",
    )
    parser.add_argument(
        "-n",
        "--dry-run",
        action=BooleanOptionalAction,
        help="perform a dry run without making changes (default: %(default)s)",
    )
    parser.add_argument(
        "-r",
        "--remote",
        dest="remote_url",
        default="git@github.com:valentjn/config.git",
        help="remote URL of Git repository to synchronize with (default: %(default)s)",
    )
    parser.add_argument(
        "direction",
        type=Direction,
        choices=Direction,
        help="direction in which the configuration parts are synchronized",
    )
    parser.add_argument(
        "paths",
        metavar="PATH",
        nargs="*",
        type=Path,
        help="files and directories to synchronize (default: all involved files, i.e., the union of the files in "
        "the computer and main branches and the files at or below the given paths)",
    )
    return parser.parse_args(string_arguments)


def get_computer_branch() -> str:
    """Get the name of the computer branch (hostname sanitized for use as a Git branch name).

    :return: Name of the computer branch.
    """
    hostname = gethostname()
    branch_name = re.sub(r"[^a-z0-9._]+", "-", hostname.lower()).strip("-.")
    if not branch_name:
        msg = f"could not determine computer branch from hostname {hostname}"
        raise RuntimeError(msg)
    return branch_name


def clone_repository(remote_url: str, directory: Path) -> None:
    """Clone the given Git repository into the specified directory, and check out the main branch.

    :param remote_url: Remote URL of the Git repository.
    :param directory: Directory to clone the repository into. Must not exist yet.
    """
    _logger.info("cloning %s", remote_url)
    run(["git", "clone", "--quiet", remote_url, directory], check=True)
    if branch_exists(directory, f"{REMOTE}/{MAIN_BRANCH}"):
        run_git(directory, "switch", MAIN_BRANCH)
    else:
        _logger.info("%s branch does not exist, creating it", MAIN_BRANCH)
        run_git(directory, "switch", "--orphan", MAIN_BRANCH)
        run_git(directory, "commit", "--allow-empty", "--message", "Initial commit")


def push(
    repository_dir: Path,
    paths: Sequence[Path],
    computer_branch: str,
    message: str,
    *,
    dry_run: bool = False,
    force: bool = False,
    interactive: bool = False,
) -> None:
    """Push the configuration parts of the local files to the remote repository.

    :param repository_dir: Path of the cloned Git repository.
    :param paths: Paths of the local files to synchronize. If empty, all involved files are used.
    :param computer_branch: Name of the computer branch.
    :param message: Commit message to use.
    :param dry_run: Whether to perform a dry run without making changes.
    :param force: Whether to resolve conflicts in favor of the local files without asking for confirmation.
    :param interactive: Whether to ask before making changes.
    """
    local_paths = resolve_local_paths(repository_dir, paths, computer_branch)
    if not local_paths:
        _logger.warning("no files to synchronize (specify paths explicitly for the first synchronization)")
        return
    computer_branch_paths = set(get_branch_paths(repository_dir, computer_branch))
    local_files = [LocalFile.read(p) for p in local_paths]
    skipped_files = [
        f.path for f in local_files if f.match is None and get_relative_path(f.path) not in computer_branch_paths
    ]
    if skipped_files:
        _logger.warning("skipping files that were not synchronized yet: %s", ", ".join(map(str, skipped_files)))
    local_files = [f for f in local_files if f.match is not None or get_relative_path(f.path) in computer_branch_paths]
    checkout_computer_branch(repository_dir, computer_branch, create_from_root=True)
    updates = [build_push_update(repository_dir, f) for f in local_files]
    changed_updates = get_confirmed_updates(updates, dry_run=dry_run, interactive=interactive)
    if changed_updates is None:
        return
    file_writes = [u for u in changed_updates if u.action == FileAction.WRITE]
    file_deletions = [u for u in changed_updates if u.action == FileAction.DELETE]
    if file_writes or file_deletions:
        write_updates(file_writes, dry_run=dry_run)
        for file_deletion in file_deletions:
            file_deletion.path.unlink(missing_ok=True)
        run_git(repository_dir, "add", "--all")
        run_git(repository_dir, "commit", "--message", message)
    else:
        _logger.info("no changes to commit")
    run_git(repository_dir, "switch", MAIN_BRANCH)
    merge_branch(repository_dir, computer_branch, force=force)
    push_branches(repository_dir, computer_branch, dry_run=dry_run)


def build_push_update(repository_dir: Path, file: LocalFile) -> FileUpdate:
    """Build the update for the upstream file corresponding to the given local file.

    :param repository_dir: Path of the cloned Git repository.
    :param file: Local file.
    :return: Update for the upstream file.
    """
    return FileUpdate(
        repository_dir / get_relative_path(file.path),
        local=False,
        action=FileAction.WRITE if file.match else FileAction.DELETE,
        text=file.match["config"] if file.match else "",
        relative_to=repository_dir,
    )


def pull(
    repository_dir: Path,
    paths: Sequence[Path],
    computer_branch: str,
    *,
    dry_run: bool = False,
    force: bool = False,
    interactive: bool = False,
) -> None:
    """Pull the configuration parts of the upstream files to the local files.

    :param repository_dir: Path of the cloned Git repository.
    :param paths: Paths of the local files to synchronize. If empty, all involved files are used.
    :param computer_branch: Name of the computer branch.
    :param force: Whether to resolve conflicts in favor of the main branch without asking for confirmation.
    :param dry_run: Whether to perform a dry run without making changes.
    :param interactive: Whether to ask before making changes.
    """
    local_paths = resolve_local_paths(repository_dir, paths, computer_branch)
    if not local_paths:
        _logger.warning("no files to synchronize (specify paths explicitly for the first synchronization)")
        return
    local_files = [LocalFile.read(p) for p in local_paths]
    checkout_computer_branch(repository_dir, computer_branch, create_from_root=False)
    merge_branch(repository_dir, MAIN_BRANCH, force=force)
    run_git(repository_dir, "switch", MAIN_BRANCH)
    subprocess = run_git(repository_dir, "merge", "--ff-only", computer_branch, check=False)
    if subprocess.returncode != 0:
        msg = f"merging {computer_branch} into {MAIN_BRANCH} is not a fast-forward merge"
        raise GitError(msg, subprocess)
    home_directory = get_home_directory()
    computer_branch_paths = set(get_branch_paths(repository_dir, computer_branch))
    updates = [
        build_pull_update(
            repository_dir,
            f,
            relative_to=home_directory,
            in_computer_branch=get_relative_path(f.path) in computer_branch_paths,
        )
        for f in local_files
    ]
    changed_updates = get_confirmed_updates(updates, dry_run=dry_run, interactive=interactive)
    if changed_updates is None:
        return
    write_updates(changed_updates, dry_run=dry_run)
    push_branches(repository_dir, computer_branch, dry_run=dry_run)


def build_pull_update(
    repository_dir: Path, file: LocalFile, *, relative_to: Path, in_computer_branch: bool
) -> FileUpdate:
    """Build the update for a local file from the corresponding upstream file.

    :param repository_dir: Path of the cloned Git repository.
    :param file: Local file.
    :param relative_to: Directory to display the path of the update relative to in log messages.
    :param in_computer_branch: Whether the local file is contained in the computer branch, i.e., whether it was part of
        the state of the last sync.
    :return: Update for the local file.
    """
    local_path = file.path
    upstream_path = repository_dir / get_relative_path(local_path)
    if (file.match is None and in_computer_branch) or (file.match is not None and not upstream_path.is_file()):
        return FileUpdate(local_path, local=True, action=FileAction.DELETE, relative_to=relative_to)
    match = file.match
    config = upstream_path.read_text()
    return FileUpdate(
        local_path,
        local=True,
        action=FileAction.WRITE,
        text=f"{file.text[: match.start('config')]}{config}{file.text[match.end('config') :]}" if match else config,
        relative_to=relative_to,
    )


def resolve_local_paths(repository_dir: Path, paths: Sequence[Path], computer_branch: str) -> list[Path]:
    """Resolve the local files to synchronize.

    The files are the local files corresponding to the relative paths in the union of the computer branch, which is the
    state of the last sync, the main branch, and the local files at or below the given paths.

    :param repository_dir: Path of the cloned Git repository.
    :param paths: Paths given on the command line. If empty, all files in all involved file sets are used.
    :param computer_branch: Name of the computer branch.
    :return: Paths of the local files to synchronize.
    """
    paths = [path.resolve() for path in paths]
    home_directory = get_home_directory()
    branch_relative_paths = {p for b in (computer_branch, MAIN_BRANCH) for p in get_branch_paths(repository_dir, b)}
    local_relative_paths = {get_relative_path(p) for p in paths if p.is_file()} | {
        get_relative_path(q) for p in paths if p.is_dir() for q in p.rglob("*") if q.is_file()
    }
    relative_paths = branch_relative_paths | local_relative_paths
    if paths:
        relative_paths = {p for p in relative_paths if any(p.is_relative_to(path) for path in paths)}
    local_paths = [home_directory / relative_path for relative_path in relative_paths]
    return sorted(local_paths)


def get_branch_paths(repository_dir: Path, branch: str) -> list[Path]:
    """Get the paths of the files in the given branch of the Git repository.

    :param repository_dir: Path of the cloned Git repository.
    :param branch: Name of the branch.
    :return: Paths of the files relative to the root of the Git repository.
    """
    remote_branch = f"{REMOTE}/{branch}"
    if not branch_exists(repository_dir, remote_branch):
        return []
    output = run_git(repository_dir, "ls-tree", "--name-only", "-r", remote_branch).stdout
    return [Path(line) for line in output.splitlines() if line]


def get_relative_path(local_path: Path) -> Path:
    """Get the path of the upstream file relative to the root of the Git repository.

    :param local_path: Path of the local file.
    :return: Path of the upstream file relative to the root of the Git repository.
    """
    local_path = local_path.resolve()
    home_directory = get_home_directory()
    try:
        relative_path = local_path.relative_to(home_directory)
    except ValueError as e:
        msg = f"{local_path} is not contained in the home directory {home_directory}"
        raise RuntimeError(msg) from e
    return relative_path


def get_home_directory() -> Path:
    """Get the home directory.

    :return: The directory denoted by the ``HOME`` environment variable, or ``Path.home()`` if that variable is not set.
    """
    return Path(environ.get("HOME") or Path.home()).resolve()


def get_changed_updates(updates: Sequence[FileUpdate], *, dry_run: bool, interactive: bool) -> list[FileUpdate]:
    """Log the diffs of the given updates and return the updates that change a file.

    :param updates: Updates to check.
    :param dry_run: Whether to log that the files would be updated instead of that they are updated.
    :param interactive: Whether to apply the updates only after confirmation, so log that the files would be updated
        instead of that they are updated.
    :return: Updates that change a file.
    """
    changed_updates = []
    for update in updates:
        display_path = update.display_path
        old_content = update.path.read_text() if update.path.is_file() else ""
        if update.action == FileAction.DELETE:
            if not update.path.exists():
                _logger.info("no changes for %s %s (already deleted)", update.display_local, display_path)
                continue
        elif old_content == update.text:
            _logger.info("no changes for %s %s", update.display_local, display_path)
            continue
        changed_updates.append(update)
        _logger.info(
            "%s %s %s", update.describe_change(prospective=dry_run or interactive), update.display_local, display_path
        )
        diff_lines = unified_diff(
            old_content.splitlines(),
            update.text.splitlines(),
            fromfile=f"a/{update.display_local}/{display_path}",
            tofile=f"b/{update.display_local}/{display_path}",
            lineterm="",
            color=True,
        )
        for line in diff_lines:
            _logger.info(line)
    return changed_updates


def get_confirmed_updates(
    updates: Sequence[FileUpdate], *, dry_run: bool, interactive: bool
) -> list[FileUpdate] | None:
    """Log the diffs of the given updates and ask the user for confirmation.

    :param updates: Updates to apply.
    :param dry_run: Whether to log that the files would be updated instead of that they are updated.
    :param interactive: Whether to ask for confirmation. If ``False``, no confirmation is required.
    :return: Updates that change a file, or ``None`` if the user declined to apply the changes.
    """
    changed_updates = get_changed_updates(updates, dry_run=dry_run, interactive=interactive)
    if not interactive or not changed_updates:
        return changed_updates
    answer = input("Apply these changes? [y/N]\n").strip().lower()
    if answer in {"y", "yes"}:
        return changed_updates
    _logger.info("changes not applied")
    return None


def write_updates(updates: Sequence[FileUpdate], *, dry_run: bool) -> None:
    """Write the given updates to the files.

    :param updates: Updates to write.
    :param dry_run: Whether to not write to local files.
    """
    for update in updates:
        if update.local and dry_run:
            continue
        if update.action == FileAction.DELETE:
            update.path.unlink(missing_ok=True)
        else:
            update.path.parent.mkdir(parents=True, exist_ok=True)
            update.path.write_text(update.text, newline="\n")


def checkout_computer_branch(repository_dir: Path, computer: str, *, create_from_root: bool) -> None:
    """Check out the computer branch, creating it if it does not exist.

    :param repository_dir: Path of the cloned Git repository.
    :param computer: Name of the computer branch.
    :param create_from_root: Where to create the computer branch from if it does not exist. If ``True``, create it at
        the root commit of the main branch. If ``False``, create it at the main branch.
    """
    if branch_exists(repository_dir, f"{REMOTE}/{computer}"):
        run_git(repository_dir, "switch", computer)
    else:
        base = (
            run_git(repository_dir, "rev-list", "--max-parents=0", MAIN_BRANCH).stdout.split()[-1]
            if create_from_root
            else MAIN_BRANCH
        )
        run_git(repository_dir, "switch", "--create", computer, base)


def branch_exists(repository_dir: Path, ref: str) -> bool:
    """Check whether the given Git reference exists.

    :param repository_dir: Path of the cloned Git repository.
    :param ref: Git reference to check.
    :return: Whether the reference exists.
    """
    return run_git(repository_dir, "rev-parse", "--verify", "--quiet", ref, check=False).returncode == 0


def merge_branch(repository_dir: Path, branch: str, *, force: bool) -> None:
    """Merge the given branch into the currently checked-out branch.

    :param repository_dir: Path of the cloned Git repository.
    :param branch: Branch to merge into the currently checked-out branch.
    :param force: Whether to resolve conflicts in favor of the given branch without asking for confirmation.
    """
    _logger.info("merging %s", branch)
    command = ["merge", "--no-edit"]
    if force:
        command += ["--strategy-option", "theirs"]
    command.append(branch)
    subprocess = run_git(repository_dir, *command, check=False)
    if subprocess.returncode == 0:
        return
    unmerged_paths = get_unmerged_paths(repository_dir)
    if not unmerged_paths:
        msg = f"merging {branch} failed"
        raise GitError(msg, subprocess)
    if force:
        _logger.info("resolving conflicts in favor of the merged branch")
        for path in unmerged_paths:
            if run_git(repository_dir, "restore", "--theirs", "--", path, check=False).returncode == 0:
                run_git(repository_dir, "add", "--", path)
            else:
                run_git(repository_dir, "rm", "--force", "--quiet", "--", path)
        run_git(repository_dir, "commit", "--no-edit")
    else:
        while unmerged_paths := get_unmerged_paths(repository_dir):
            _logger.warning("conflicts in:\n%s", "\n".join(unmerged_paths))
            answer = (
                input(f"Resolve and stage the conflicts in {repository_dir}, then type 'y' to continue: ")
                .strip()
                .lower()
            )
            if answer != "y":
                msg = "merge aborted by user"
                raise RuntimeError(msg)
        run_git(repository_dir, "add", "--all")
        run_git(repository_dir, "commit", "--no-edit")


def get_unmerged_paths(repository_dir: Path) -> list[str]:
    """Get the paths of the files with unresolved merge conflicts.

    :param repository_dir: Path of the cloned Git repository.
    :return: Paths of the files with unresolved merge conflicts.
    """
    output = run_git(repository_dir, "diff", "--name-only", "--diff-filter=U").stdout
    return [L for L in output.splitlines() if L]


def has_commits_to_push(repository_dir: Path, computer_branch: str) -> bool:
    """Check whether the main branch or the computer branch has commits that are not in the remote repository.

    :param repository_dir: Path of the cloned Git repository.
    :param computer_branch: Name of the computer branch.
    :return: Whether there are commits to push.
    """
    for branch in (MAIN_BRANCH, computer_branch):
        remote_ref = f"{REMOTE}/{branch}"
        if not branch_exists(repository_dir, remote_ref):
            return True
        if int(run_git(repository_dir, "rev-list", "--count", f"{remote_ref}..{branch}").stdout) > 0:
            return True
    return False


def push_branches(repository_dir: Path, computer_branch: str, *, dry_run: bool = False) -> None:
    """Push the main branch and the computer branch to the remote repository.

    :param repository_dir: Path of the cloned Git repository.
    :param computer_branch: Name of the computer branch.
    :param dry_run: Whether to perform a dry run without actually pushing.
    """
    if not has_commits_to_push(repository_dir, computer_branch):
        _logger.info("nothing to push")
        return
    if dry_run:
        _logger.info("would push %s and %s", MAIN_BRANCH, computer_branch)
        return
    _logger.info("pushing %s and %s", MAIN_BRANCH, computer_branch)
    run_git(repository_dir, "push", REMOTE, MAIN_BRANCH, computer_branch)


def run_git(repository_dir: Path, *arguments: str, check: bool = True) -> CompletedProcess[str]:
    """Run a Git command in the given repository.

    :param repository_dir: Path of the Git repository.
    :param arguments: Arguments to pass to Git.
    :param check: Whether to raise an exception if the command fails.
    :return: Result of the command.
    """
    command = ["git", *arguments]
    subprocess = run(command, check=False, cwd=repository_dir, capture_output=True, text=True)
    if check and subprocess.returncode != 0:
        raise GitError(shlex.join(shlex.quote(a) for a in command), subprocess)
    return subprocess


if __name__ == "__main__":
    main()
