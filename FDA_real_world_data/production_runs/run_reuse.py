"""Keep what has not changed: a staging table or an analysis is built again only when its code,
a constant it reads, or one of its inputs has changed since the build on record.

The staging driver and the analyses driver call each build through this file. A build is one
call of a staging file's run() or of an analysis's entry function, with its arguments.

What is read for a build, before it runs
  1. Its code. Starting at the function called, every function, class, and constant of this
     project that the function can reach by name is read, each given a short hash: a function
     by its compiled code (so a comment, a blank line, or the function's own docstring changes
     nothing), a constant by its value. A constant of cohort_constants.py is therefore part of
     a build only when the build's code names it. Each file's module-level statements that are
     not a definition, an import, or a plain assignment (a plotting default set at import, for
     example) are hashed as one more part.
  2. The record of the latest earlier build of the same call (the record table below).
  3. The Delta version of each table that build read and wrote, and the hash of each file of
     this project it read and wrote.

What is done
  The build is kept, and nothing runs, when a record exists, every part of the code has the
  hash on record, every table it read is at the version on record, every file it read has the
  hash on record, and every table and file it wrote is still as that build left it. Otherwise
  it runs, and the line printed says what changed.

  A build that can never be kept (below) would otherwise make every build that reads its
  table run again on every run, because each build of it gives the table a new version. So
  after such a build a fingerprint of each table it wrote is taken (its columns and its
  rows, in any order) and recorded with the oldest version of the table since which each
  build of it left that same content, with no other write in between. A build that read the
  table at that version or later is kept although the version has moved on.

  While a build runs it is watched, so nothing has to be declared: the tables named in the SQL
  it sends and in spark.table(), the tables it writes with CREATE TABLE or saveAsTable, and
  the files of this project it opens (Python's audit hook for file opens). A build that cannot
  be watched in full is recorded as not reusable, and the next run builds it again: one that
  uses a part of the Spark session this file does not watch, reads a table by a name that is
  not catalog.schema.table, reads a table whose history cannot be read, or writes nothing.

What is produced
  dev.fda_510k_rwd.run_reuse_record, one row per build that ran: the call, the hash of each
  part of its code, the tables and files it read and wrote with their versions and hashes,
  when it was built and by which run, and why it is not reusable when it is not. No row holds
  a user id or a count of users; a content fingerprint is a short hash, of no use for reading
  a row back.

Limits
  A table's version is that of its latest data-changing operation (export_loop_user_records.
  latest_data_version), so a rebuilt input counts as changed even when its rows came out the
  same, except the table of a build that cannot be kept (above). A file read by a library that opens it outside Python (none does today) is not seen.
  A function reached only through a name built at run time (getattr with a computed name) is
  not seen; a file of this project loaded while the build runs is seen as a file it read.

The two switches
  REUSE_UNCHANGED  False: every build runs and nothing is recorded, as before this file.
  FORCE_REBUILD    True: every build runs and is recorded. Set it for the run of record.
"""

import ast
import contextlib
import datetime as dt
import dis
import enum
import functools
import hashlib
import importlib.util
import json
import logging
import os
import re
import sys
import time
import types

# Set to False to run every build and record nothing.
REUSE_UNCHANGED = True
# Set to True to run every build whatever the record says, and record it (the run of record).
FORCE_REBUILD = False

RECORD_TABLE_NAME = "run_reuse_record"
RECORD_SCHEMA = ("unit string, parts string, inputs string, outputs string, built_at_utc string, "
                 "run string, seconds double, not_reusable string")
# The catalogs a table name can begin with. A dotted name after FROM or JOIN that does not
# begin with one of these cannot be followed, and its build is not reusable.
KNOWN_CATALOGS = ("dev", "prod")
# The parts of the Spark session a build may use without losing sight of what it reads:
# sql() and table() are watched, and these read no table by themselves.
PASSED_THROUGH = ("catalog", "createDataFrame", "udf", "conf", "version", "sparkContext", "range")
# How many characters of a SHA-256 a part's hash keeps, and how many changed parts a line names.
HASH_CHARACTERS = 16
CHANGES_NAMED = 5
# How deep the attributes of an object of another library are read for a constant's value.
OBJECT_DEPTH = 4
FILE_HASH_BLOCK_BYTES = 1 << 20
LOG_LABEL = "[reuse]"
ARGUMENTS_PART = "<arguments>"
MODULE_LEVEL_PART = "<module-level statements>"
RUN_TIME_CONTAINER = "a container filled at run time"


def short_hash(value):
    """The hash of a JSON-able value: the same for the same value in any process."""
    text = json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:HASH_CHARACTERS]


def file_hash(path):
    """The SHA-256 of a file's bytes, or None when it cannot be read."""
    digest = hashlib.sha256()
    try:
        with open(path, "rb") as handle:
            for block in iter(lambda: handle.read(FILE_HASH_BLOCK_BYTES), b""):
                digest.update(block)
    except OSError:
        return None
    return digest.hexdigest()


# ---------------------------------------------------------------------------
# The code of a build: every part it can reach by name, each with its hash
# ---------------------------------------------------------------------------

class CodeReader:
    """Reads the parts of a build's code under `code_root`. parts_of() returns {part: hash}."""

    def __init__(self, code_root):
        self.code_root = os.path.abspath(code_root)
        self._module_level = {}       # file -> (hash of its module-level statements, names of run-time containers)
        self._walking = set()         # ids of the objects whose attributes are being read

    def is_local(self, path):
        """Whether a file is part of this project's code."""
        if not path or not isinstance(path, str) or path.startswith("<"):
            return False               # "<string>" and the like: code a library generated, in no file
        path = os.path.abspath(path)
        return any(path.startswith(root + os.sep) for root in {self.code_root, os.path.realpath(self.code_root)})

    def relative(self, path):
        path = os.path.abspath(path)
        for root in (self.code_root, os.path.realpath(self.code_root)):
            if path.startswith(root + os.sep):
                return os.path.relpath(path, root).replace(os.sep, "/")
        return path

    def parts_of(self, function, arguments):
        """{part: hash} for one call: every function, class, and constant of the project the
        function reaches by name, the module-level statements of each file among them, and
        the call's arguments. Raises ValueError when the function is not this project's."""
        function = original_of(function)
        if not isinstance(function, types.FunctionType) or not self.is_local(function.__code__.co_filename):
            raise ValueError(f"{getattr(function, '__qualname__', function)!r} is not a function of this project")
        parts = {}
        self._function(function, parts)
        parts[ARGUMENTS_PART] = short_hash(self._value(arguments, parts))
        return parts

    # -- functions and classes ------------------------------------------------

    def _function(self, function, parts):
        """Read one function into `parts` and return its part name."""
        function = original_of(function)
        code = function.__code__
        if not self.is_local(code.co_filename):
            return f"external:{function.__module__}.{function.__qualname__}"
        file = self.relative(code.co_filename)
        own_code = self._code(code, function.__doc__)
        name = f"{file}:{function.__qualname__}"
        if "<" in function.__qualname__:
            # a lambda or a function made inside another: told apart by its own code
            name += f"#{short_hash(own_code)}"
        if name in parts:
            return name
        parts[name] = None                     # marks it as being read, so a cycle stops here
        own = [own_code, self._value(function.__defaults__, parts), self._value(function.__kwdefaults__, parts)]
        for cell in function.__closure__ or ():
            try:
                own.append(self._value(cell.cell_contents, parts))
            except ValueError:                 # an empty cell
                own.append(None)
        names = self._names(code)
        self._read_module_level(code.co_filename, parts)
        for global_name in sorted(names & set(function.__globals__)):
            value = function.__globals__[global_name]
            if isinstance(value, types.ModuleType):
                module_file = getattr(value, "__file__", None)
                if self.is_local(module_file):
                    # a module of this project: the attributes the function can name
                    self._read_module_level(module_file, parts)
                    for attribute in sorted(names & set(vars(value))):
                        self._global(module_file, attribute, vars(value)[attribute], parts)
                continue
            self._global(code.co_filename, global_name, value, parts)
        # A module of this project imported inside the function is read like one held as a
        # global: the attributes the function can name.
        for module_name in sorted(self._imports(code)):
            module = self._imported_module(module_name, name)
            if module is not None:
                self._read_module_level(module.__file__, parts)
                for attribute in sorted(names & set(vars(module))):
                    self._global(module.__file__, attribute, vars(module)[attribute], parts)
        parts[name] = short_hash(own)
        return name

    def _imports(self, code):
        """The modules a compiled function imports when it runs, the functions made inside it included."""
        modules = {instruction.argval for instruction in dis.get_instructions(code) if instruction.opname == "IMPORT_NAME"}
        for constant in code.co_consts:
            if isinstance(constant, types.CodeType):
                modules |= self._imports(constant)
        return modules

    def _imported_module(self, module_name, importer):
        """The module of this project a function imports when it runs, loaded if it is not
        yet; None for a module of another library. A module that cannot be found before the
        build cannot be read, so the build is not kept (ValueError)."""
        module = sys.modules.get(module_name)
        if module is None:
            try:
                found = importlib.util.find_spec(module_name)
            except (ImportError, ValueError):
                found = None
            if found is None:
                raise ValueError(f"{importer} imports {module_name} when it runs, and that module cannot be found before the build")
            if not self.is_local(found.origin):
                return None
            module = importlib.import_module(module_name)
        return module if self.is_local(getattr(module, "__file__", None)) else None

    def _code(self, code, docstring):
        """A compiled function as a JSON-able value: its instructions, constants, and names.
        Line numbers are not part of it, and neither is the function's own docstring."""
        constants = []
        for index, constant in enumerate(code.co_consts):
            if isinstance(constant, types.CodeType):
                constants.append(["code", self._code(constant, None)])
            elif index == 0 and docstring is not None and constant == docstring:
                continue
            else:
                constants.append(self._value(constant, {}))
        return [code.co_code.hex(), constants, list(code.co_names), list(code.co_varnames), list(code.co_freevars),
                code.co_argcount, code.co_kwonlyargcount, code.co_posonlyargcount, code.co_flags]

    def _names(self, code):
        """Every name a compiled function uses, the functions made inside it included."""
        names = set(code.co_names)
        for constant in code.co_consts:
            if isinstance(constant, types.CodeType):
                names |= self._names(constant)
        return names

    def _class(self, cls, parts):
        """Read one class into `parts` and return its part name."""
        module = sys.modules.get(cls.__module__)
        file = getattr(module, "__file__", None)
        if file is None:
            functions = [value for value in vars(cls).values() if isinstance(value, types.FunctionType)]
            file = functions[0].__code__.co_filename if functions else None
        if not self.is_local(file):
            return f"external:{cls.__module__}.{cls.__qualname__}"
        name = f"{self.relative(file)}:{cls.__qualname__}"
        if name in parts:
            return name
        parts[name] = None
        own = [self._value(list(cls.__bases__), parts)]
        for attribute, value in sorted(vars(cls).items()):
            if attribute in ("__dict__", "__weakref__", "__module__", "__doc__", "__qualname__", "__firstlineno__",
                             "__static_attributes__"):
                continue
            if isinstance(value, (staticmethod, classmethod)):
                value = value.__func__
            elif isinstance(value, property):
                value = [value.fget, value.fset, value.fdel]
            own.append([attribute, self._value(value, parts)])
        parts[name] = short_hash(own)
        return name

    # -- constants ------------------------------------------------------------

    def _global(self, module_file, name, value, parts):
        """Read one module-level name: a function or a class as its own part, anything else
        as a constant named by the file that holds it."""
        if isinstance(value, types.FunctionType) or hasattr(value, REUSE_ORIGINAL):
            self._function(value, parts)
            return
        if isinstance(value, type):
            self._class(value, parts)
            return
        part = f"{self.relative(module_file)}:{name}"
        if part in parts:
            return
        if name in self._read_module_level(module_file, parts)[1]:
            parts[part] = RUN_TIME_CONTAINER
            return
        parts[part] = short_hash(self._value(value, parts))

    def _value(self, value, parts, depth=0):
        """A constant as a JSON-able value that is the same in every process. A function or
        a class inside it is read into `parts` and named here."""
        if value is None or isinstance(value, (bool, int, str)):
            return value
        if isinstance(value, float):
            return ["float", repr(value)]
        if isinstance(value, complex):
            return ["complex", repr(value)]
        if isinstance(value, (bytes, bytearray)):
            return ["bytes", hashlib.sha256(bytes(value)).hexdigest()]
        if isinstance(value, enum.Enum):
            return ["enum", f"{type(value).__module__}.{type(value).__qualname__}", value.name, self._value(value.value, parts)]
        if isinstance(value, (list, tuple)):
            return [self._value(item, parts, depth) for item in value]
        if isinstance(value, dict):
            items = [[json.dumps(self._value(key, parts, depth), sort_keys=True, default=str), self._value(item, parts, depth)]
                     for key, item in value.items()]
            return ["dict", sorted(items, key=lambda pair: pair[0])]
        if isinstance(value, (set, frozenset)):
            return ["set", sorted(json.dumps(self._value(item, parts, depth), sort_keys=True, default=str) for item in value)]
        if isinstance(value, types.FunctionType) or hasattr(value, REUSE_ORIGINAL):
            return ["function", self._function(value, parts)]
        if isinstance(value, types.MethodType):
            return ["method", self._function(value.__func__, parts), self._value(value.__self__, parts, depth + 1)]
        if isinstance(value, functools.partial):
            return ["partial", self._value(value.func, parts), self._value(value.args, parts), self._value(value.keywords, parts)]
        if isinstance(value, type):
            return ["class", self._class(value, parts)]
        if isinstance(value, types.ModuleType):
            return ["module", self._whole_module(value, parts)]
        if isinstance(value, re.Pattern):
            return ["pattern", value.pattern, value.flags]
        if isinstance(value, (dt.date, dt.time, dt.timedelta, dt.timezone)):
            return ["time", repr(value)]
        if isinstance(value, logging.Logger):
            return ["logger", value.name]
        if hasattr(value, "__wrapped__"):       # functools.lru_cache and the like: the function, not what it holds
            return ["wrapped", self._value(value.__wrapped__, parts, depth)]
        if callable(value) and not hasattr(value, "__dict__"):
            return ["external", f"{getattr(value, '__module__', '')}.{getattr(value, '__qualname__', type(value).__name__)}"]
        return self._object(value, parts, depth)

    def _object(self, value, parts, depth):
        """An object of a class: of another library by what it says of itself, of this
        project by its class and its attributes."""
        cls = type(value)
        kind = f"{cls.__module__}.{cls.__qualname__}"
        library = cls.__module__.split(".")[0]
        if library == "pyspark" and hasattr(value, "json"):
            return ["spark type", value.json()]
        if library == "numpy" and hasattr(value, "tolist"):
            return ["numpy", str(getattr(value, "dtype", "")), self._value(value.tolist(), parts, depth)]
        if library == "pandas" and hasattr(value, "shape"):
            try:
                import pandas
                return ["pandas", kind, list(value.shape), int(pandas.util.hash_pandas_object(value, index=True).sum())]
            except Exception:  # noqa: BLE001  (a frame that cannot be hashed is named by its shape)
                return ["pandas", kind, list(value.shape)]
        text = repr(value)
        if " at 0x" not in text:
            return ["value", kind, text]
        # No stable text: read its public attributes, a few levels deep.
        if depth >= OBJECT_DEPTH or id(value) in self._walking or not hasattr(value, "__dict__"):
            return ["object", kind]
        self._walking.add(id(value))
        try:
            attributes = {name: self._value(item, parts, depth + 1)
                          for name, item in vars(value).items() if not name.startswith("_")}
        finally:
            self._walking.discard(id(value))
        return ["object", self._value(cls, parts), ["dict", sorted([name, item] for name, item in attributes.items())]]

    def _whole_module(self, module, parts):
        """A module held as a value: every public name of it, when it is this project's."""
        file = getattr(module, "__file__", None)
        if not self.is_local(file):
            return f"external:{module.__name__}"
        name = f"{self.relative(file)}:<every name>"
        if name not in parts:
            parts[name] = None
            self._read_module_level(file, parts)
            for global_name, value in sorted(vars(module).items()):
                if not global_name.startswith("__") and not isinstance(value, types.ModuleType):
                    self._global(file, global_name, value, parts)
            parts[name] = "read"
        return name

    # -- the statements of a file that are not definitions --------------------

    def _read_module_level(self, file, parts):
        """Hash a file's module-level statements that are not a definition, an import, a
        plain assignment to a name, the docstring, or the `if __name__` block: what a file
        does on import besides defining things. Also finds the names assigned an empty
        container at module level, which the code fills at run time. Returns (hash, names)."""
        key = os.path.abspath(file)
        if key not in self._module_level:
            with open(file, encoding="utf-8") as handle:
                tree = ast.parse(handle.read())
            kept, containers = [], set()
            for index, statement in enumerate(tree.body):
                if isinstance(statement, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Import, ast.ImportFrom)):
                    continue
                if index == 0 and isinstance(statement, ast.Expr) and isinstance(statement.value, ast.Constant):
                    continue
                if isinstance(statement, (ast.Assign, ast.AnnAssign)):
                    targets = statement.targets if isinstance(statement, ast.Assign) else [statement.target]
                    if all(isinstance(target, ast.Name) for target in targets):
                        if _is_empty_container(statement.value):
                            containers |= {target.id for target in targets}
                        continue
                if isinstance(statement, ast.If) and "__name__" in ast.dump(statement.test):
                    continue
                kept.append(ast.dump(statement))
            self._module_level[key] = (short_hash(kept), containers)
        parts[f"{self.relative(file)}:{MODULE_LEVEL_PART}"] = self._module_level[key][0]
        return self._module_level[key]


def _is_empty_container(node):
    """Whether a module-level value is an empty dict, list, or set."""
    if isinstance(node, (ast.Dict, ast.List, ast.Set)):
        return not (node.keys if isinstance(node, ast.Dict) else node.elts)
    return (isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id in ("dict", "list", "set")
            and not node.args and not node.keywords)


# The attribute a function called through the record carries: the function it stands for.
REUSE_ORIGINAL = "_run_reuse_original"


def original_of(function):
    """The function a stand-in made by Reuse.calling_through() stands for; otherwise the function."""
    return getattr(function, REUSE_ORIGINAL, function)


def changed_parts(recorded, current):
    """The names of the parts whose hash differs, that are new, or that are gone, sorted."""
    return sorted(name for name in set(recorded) | set(current) if recorded.get(name) != current.get(name))


# ---------------------------------------------------------------------------
# The tables a statement reads and writes
# ---------------------------------------------------------------------------

_LITERALS_AND_COMMENTS = re.compile(r"'(?:[^'\\]|\\.|'')*'|\"(?:[^\"\\]|\\.)*\"|--[^\n]*|/\*.*?\*/", re.S)
# FROM as a keyword of an expression, not of a query: EXTRACT(x FROM y), IS DISTINCT FROM,
# TRIM(x FROM y), SUBSTRING(x FROM n).
_FROM_IN_AN_EXPRESSION = re.compile(r"\bDISTINCT\s+FROM\b|\b(?:EXTRACT|TRIM|SUBSTRING|SUBSTR|OVERLAY)\s*\([^()]*?\bFROM\b",
                                    re.I | re.S)
_NAME = r"([\w.]+)"
_CREATED = re.compile(r"\bCREATE\s+(?:OR\s+REPLACE\s+)?(TEMP(?:ORARY)?\s+)?(?:TABLE|VIEW)\s+(?:IF\s+NOT\s+EXISTS\s+)?" + _NAME, re.I)
_WRITTEN = [re.compile(pattern, re.I) for pattern in (
    r"\bINSERT\s+(?:INTO|OVERWRITE)\s+(?:TABLE\s+)?" + _NAME,
    r"\bMERGE\s+INTO\s+" + _NAME,
    r"\bDROP\s+TABLE\s+(?:IF\s+EXISTS\s+)?" + _NAME,
    r"\bALTER\s+TABLE\s+" + _NAME,
    r"\bTRUNCATE\s+TABLE\s+" + _NAME,
    r"\bDELETE\s+FROM\s+" + _NAME,
    r"\bUPDATE\s+" + _NAME + r"\s+SET\b",
)]
# A view dropped by a name with no dot is a temporary view of the build, not a table.
_VIEW_DROPPED = re.compile(r"\bDROP\s+VIEW\s+(?:IF\s+EXISTS\s+)?" + _NAME, re.I)
_THREE_PART_NAME = re.compile(r"(?<![\w.])(\w+)\.(\w+)\.(\w+)")
_AFTER_FROM_OR_JOIN = re.compile(r"\b(?:FROM|JOIN)\s+" + _NAME, re.I)


def tables_of_statement(text, catalogs=KNOWN_CATALOGS):
    """The tables one SQL statement writes and reads, and the names it reads that cannot be
    followed, as (written, read, not_followed). Pure.

    String literals and comments are removed first. A table is a catalog.schema.table name
    whose catalog is known. A name with no dot after FROM or JOIN is a view or a named
    subquery of the statement; a dotted name there that is not such a table cannot be followed."""
    text = _LITERALS_AND_COMMENTS.sub(" ", text).replace("`", "")
    written = set()
    for match in _CREATED.finditer(text):
        if match.group(1) is None:
            written.add(match.group(2))
    for pattern in _WRITTEN:
        written |= {match.group(1) for match in pattern.finditer(text)}
    written |= {match.group(1) for match in _VIEW_DROPPED.finditer(text) if "." in match.group(1)}
    named = {".".join(match.groups()) for match in _THREE_PART_NAME.finditer(text) if match.group(1) in catalogs}
    queried = _FROM_IN_AN_EXPRESSION.sub(" ", text)
    not_followed = set()
    for match in _AFTER_FROM_OR_JOIN.finditer(queried):
        name = match.group(1)
        pieces = name.split(".")
        if len(pieces) > 1 and not (len(pieces) >= 3 and pieces[0] in catalogs):
            not_followed.add(name)
    not_followed |= {name for name in written if not (len(name.split(".")) == 3 and name.split(".")[0] in catalogs)}
    return written, named - written, not_followed


# ---------------------------------------------------------------------------
# Watching a build
# ---------------------------------------------------------------------------

_WRITE_FLAGS = os.O_WRONLY | os.O_RDWR | os.O_APPEND | os.O_CREAT | os.O_TRUNC
# The build being watched, read by the audit hook; None between builds.
_WATCHED = None
_AUDIT_HOOK_ADDED = False


def _audit_hook(event, arguments):
    """Python calls this for every audited event of the process; only a file opened while a
    build is watched is noted. An audit hook cannot be removed, so it does nothing otherwise."""
    watched = _WATCHED
    if watched is None or event != "open":
        return
    try:
        watched.file_opened(*arguments[:3])
    except Exception:  # noqa: BLE001  (a failure here must never stop a file being opened)
        pass


class Watch:
    """What one build read and wrote while it ran."""

    def __init__(self, table_versions, catalogs=KNOWN_CATALOGS):
        self._table_versions = table_versions
        self._catalogs = catalogs
        self.tables_read = {}          # table -> (version, why) when it was first read
        self.tables_written = set()
        self.files_read = set()
        self.files_written = set()
        self.not_followed = []         # why the build cannot be reused, if anything

    def statement(self, text):
        written, read, not_followed = tables_of_statement(text, self._catalogs)
        self.tables_written |= written
        for table in sorted(read):
            self.table_read(table)
        for name in sorted(not_followed):
            self.cannot_follow(f"a statement names {name}, which is not a catalog.schema.table name")

    def table_read(self, name):
        name = str(name).replace("`", "")
        pieces = name.split(".")
        if len(pieces) == 1:
            return                     # a temporary view of the build
        if len(pieces) != 3 or pieces[0] not in self._catalogs:
            self.cannot_follow(f"it reads {name}, which is not a catalog.schema.table name")
            return
        if name not in self.tables_read and name not in self.tables_written:
            # the version is read before the statement runs, so a write to the table during
            # the build leaves the record behind and the next run builds again
            self.tables_read[name] = self._table_versions.version(name)

    def table_written(self, name):
        self.tables_written.add(str(name).replace("`", ""))

    def file_opened(self, path, mode=None, flags=None):
        if isinstance(path, bytes):
            path = os.fsdecode(path)
        elif not isinstance(path, str):
            if isinstance(path, int) or not hasattr(path, "__fspath__"):
                return
            path = os.fspath(path)
        writing = any(letter in mode for letter in "wax+") if isinstance(mode, str) else bool(flags and flags & _WRITE_FLAGS)
        (self.files_written if writing else self.files_read).add(os.path.abspath(path))

    def cannot_follow(self, why):
        if why not in self.not_followed:
            self.not_followed.append(why)


class WatchedSession:
    """The Spark session a watched build is given: sql() and table() note the tables named
    and pass the call on; anything not on PASSED_THROUGH is passed on and noted as unwatched."""

    def __init__(self, spark, watch):
        self._spark = spark
        self._watch = watch

    def sql(self, text, *arguments, **keywords):
        self._watch.statement(text)
        return self._spark.sql(text, *arguments, **keywords)

    def table(self, name):
        self._watch.table_read(name)
        return self._spark.table(name)

    def __getattr__(self, name):
        if name not in PASSED_THROUGH:
            self._watch.cannot_follow(f"it uses spark.{name}, which is not watched")
        return getattr(self._spark, name)


def _table_writer_classes():
    """The DataFrame writer classes of the installed pyspark (the classic one, and the one of
    Spark Connect, which a Databricks notebook may use); none when pyspark is not installed."""
    classes = []
    for module_name in ("pyspark.sql.readwriter", "pyspark.sql.connect.readwriter"):
        try:
            module = importlib.import_module(module_name)
            classes.append(module.DataFrameWriter)
        except Exception:  # noqa: BLE001  (a missing writer class is simply not watched)
            continue
    return classes


@contextlib.contextmanager
def watching(watch):
    """For the length of the block: file opens are noted on `watch`, and so is every table a
    DataFrame is saved as (saveAsTable, insertInto), which no SQL statement shows."""
    global _WATCHED, _AUDIT_HOOK_ADDED
    if not _AUDIT_HOOK_ADDED:
        sys.addaudithook(_audit_hook)
        _AUDIT_HOOK_ADDED = True
    replaced = []
    for writer in _table_writer_classes():
        for method in ("saveAsTable", "insertInto"):
            original = vars(writer).get(method)
            if original is None:
                continue

            def noting(self, name, *arguments, _original=original, **keywords):
                watch.table_written(name)
                return _original(self, name, *arguments, **keywords)

            setattr(writer, method, noting)
            replaced.append((writer, method, original))
    previous, _WATCHED = _WATCHED, watch
    try:
        yield
    finally:
        _WATCHED = previous
        for writer, method, original in replaced:
            setattr(writer, method, original)


# ---------------------------------------------------------------------------
# Table versions and the record
# ---------------------------------------------------------------------------

class TableVersions:
    """The version of each table in this run, read once and read again after a build wrote it."""

    def __init__(self, spark, latest_data_version):
        self._spark = spark
        self._latest_data_version = latest_data_version
        self._known = {}

    def version(self, table):
        """(version, why): the version of the table's latest data-changing operation, or
        None with the reason it cannot be named."""
        if table not in self._known:
            self._known[table] = tuple(self._latest_data_version(self._spark, table))
        return self._known[table]

    def forget(self, table):
        self._known.pop(table, None)

    def forget_all(self):
        """Forget every version read so far, so each is read again when next asked for: after a
        build that could not be watched in full, which may have written a table unseen."""
        self._known.clear()


def table_content(spark, table):
    """A fingerprint of a table's columns and rows, whatever the order of the rows, as
    (fingerprint, why). The fingerprint is None when it cannot be taken, and `why` says so.

    Reads the whole table once: the number of rows, and the sum and the exclusive-or of a
    64-bit hash of each row. No value of a row leaves Spark."""
    try:
        columns = [[field.name, field.dataType.simpleString()] for field in spark.table(table).schema.fields]
        if not columns:
            return None, f"the columns of {table} cannot be read"
        hashed = "xxhash64(" + ", ".join("`" + name.replace("`", "``") + "`" for name, _ in columns) + ")"
        row = spark.sql(f"SELECT COUNT(*) AS n_rows, SUM(CAST({hashed} AS DECIMAL(38, 0))) AS hash_sum, "
                        f"BIT_XOR({hashed}) AS hash_xor FROM {table}").collect()[0]
        return short_hash([columns, int(row["n_rows"]), str(row["hash_sum"]), str(row["hash_xor"])]), None
    except Exception as error:  # noqa: BLE001  (no fingerprint means: the readers are built again, as before)
        return None, f"the content of {table} cannot be read ({type(error).__name__})"


class RecordTable:
    """The record of builds in a Delta table: read whole once, one row appended per build."""

    def __init__(self, spark, table):
        self._spark = spark
        self.table = table

    def read(self):
        """{unit: its latest row as a dict}; empty when the table does not exist yet."""
        if not self._spark.catalog.tableExists(self.table):
            return {}
        latest = {}
        for row in self._spark.table(self.table).collect():
            row = row.asDict()
            if row["unit"] not in latest or row["built_at_utc"] >= latest[row["unit"]]["built_at_utc"]:
                latest[row["unit"]] = row
        return latest

    def append(self, row):
        columns = [column.split()[0] for column in RECORD_SCHEMA.split(", ")]
        frame = self._spark.createDataFrame([tuple(row[column] for column in columns)], schema=RECORD_SCHEMA)
        frame.write.mode("append").saveAsTable(self.table)


class MemoryRecord:
    """The record held in memory: for the tests, and for a run that must not write a table."""

    def __init__(self, rows=None):
        self.rows = dict(rows or {})
        self.table = "(memory)"

    def read(self):
        return dict(self.rows)

    def append(self, row):
        self.rows[row["unit"]] = dict(row)


# ---------------------------------------------------------------------------
# The decision, and the call
# ---------------------------------------------------------------------------

def decide(recorded, parts, table_version, table_exists, file_hash_of, force=False, same_content_since=None):
    """Whether a build runs, as (build, reason). No Spark of its own: `table_version(table)`
    gives (version, why), `table_exists(table)` a bool, `file_hash_of(relative path)` a hash
    or None. `recorded` is the latest row of the record for this call, None when there is none.
    `same_content_since(table)` gives (version, since) when the record shows the table holds,
    at `version`, the content it has held since version `since`; None otherwise."""
    if force:
        return True, "a rebuild was forced (FORCE_REBUILD)"
    if recorded is None:
        return True, "no earlier build is on record"
    if recorded.get("not_reusable"):
        return True, f"the earlier build cannot be reused: {recorded['not_reusable']}"
    changed = changed_parts(json.loads(recorded["parts"]), parts)
    if changed:
        more = "" if len(changed) <= CHANGES_NAMED else f", and {len(changed) - CHANGES_NAMED} more"
        return True, f"changed since the earlier build: {', '.join(changed[:CHANGES_NAMED])}{more}"
    inputs, outputs = json.loads(recorded["inputs"]), json.loads(recorded["outputs"])
    same_content = []
    for table, version in sorted(inputs["tables"].items()):
        current, why = table_version(table)
        if current is None:
            return True, why
        if current != version:
            content = same_content_since(table) if same_content_since is not None else None
            if content is not None and content[0] == current and version is not None and content[1] <= version <= current:
                same_content.append(f"{table} was rebuilt with the same content (read at version {version}, now at {current})")
                continue
            return True, f"{table} is at version {current}, and the earlier build read version {version}"
    for path, recorded_hash in sorted(inputs["files"].items()):
        if file_hash_of(path) != recorded_hash:
            return True, f"{path}, which the earlier build read, has changed or is gone"
    for table, version in sorted(outputs["tables"].items()):
        if not table_exists(table):
            return True, f"{table}, which the earlier build wrote, does not exist"
        current, why = table_version(table)
        if current != version:
            return True, f"{table} was written after the earlier build (version {current}, built at {version})"
    for path, recorded_hash in sorted(outputs["files"].items()):
        if file_hash_of(path) != recorded_hash:
            return True, f"{path}, which the earlier build wrote, has changed or is gone"
    read = len(inputs["tables"]) + len(inputs["files"])
    reason = f"built {recorded['built_at_utc']} by {recorded['run']}; its code and its {read} input(s) are unchanged"
    return False, "; ".join([reason] + same_content)


def unit_name(code_reader, function, arguments, keywords):
    """The name a call is recorded under: its file, its function, and its arguments."""
    function = original_of(function)
    shown = [repr(value) for value in arguments] + [f"{name}={value!r}" for name, value in sorted(keywords.items())]
    return f"{code_reader.relative(function.__code__.co_filename)}:{function.__qualname__}({', '.join(shown)})"


class Reuse:
    """One run's use of the record. call() runs a build or keeps it; `outcomes` lists each
    call of the run as {"unit", "built", "reason", "seconds", "built_at_utc", "run"}."""

    def __init__(self, spark, code_root, record, latest_data_version, run_label, enabled=True, force=False,
                 emit=print, now=None, catalogs=KNOWN_CATALOGS, content_of=table_content):
        self._spark = spark
        self._code_root = os.path.abspath(code_root)
        self._record = record
        self._run_label = run_label
        self.enabled = enabled
        self._force = force
        self._emit = emit
        self._now = now if now is not None else (lambda: dt.datetime.now(dt.timezone.utc))
        self._catalogs = catalogs
        self._code_reader = CodeReader(code_root)
        self._table_versions = TableVersions(spark, latest_data_version)
        self._content_of = content_of
        self._content_index = None     # {table: (version, since)} from the record; None when a row was added since
        self._recorded = None          # the record, read at the first call
        self._in_a_build = False
        self._mark = 0
        self.outcomes = []

    # -- what the drivers call ------------------------------------------------

    def call(self, function, spark, *arguments, **keywords):
        """Call function(spark, ...) unless the record shows it need not run. Returns what
        the function returns, None when the build is kept."""
        if not self.enabled or self._in_a_build or isinstance(spark, WatchedSession):
            # reuse is off, or this call is part of the build being watched
            started = time.monotonic()
            result = function(spark, *arguments, **keywords)
            if not self._in_a_build and not isinstance(spark, WatchedSession):
                self.outcomes.append({"unit": getattr(function, "__qualname__", str(function)), "built": True,
                                      "reason": "reuse is off (REUSE_UNCHANGED)", "seconds": time.monotonic() - started,
                                      "built_at_utc": None, "run": self._run_label})
            return result
        if self._recorded is None:
            self._recorded = self._record.read()
        try:
            unit = unit_name(self._code_reader, function, arguments, keywords)
            parts = self._code_reader.parts_of(function, [list(arguments), keywords])
            unreadable = None
        except Exception as error:  # noqa: BLE001  (code that cannot be read is built, never kept)
            unit = getattr(function, "__qualname__", str(function))
            parts, unreadable = {}, f"its code could not be read ({type(error).__name__}: {error})"
        recorded = self._recorded.get(unit)
        if unreadable is not None:
            build, reason = True, unreadable
        else:
            build, reason = decide(recorded, parts, self._table_versions.version, self._spark.catalog.tableExists,
                                   lambda path: file_hash(os.path.join(self._code_root, path)), force=self._force,
                                   same_content_since=self._same_content_since)
        if not build:
            self._emit(f"{LOG_LABEL} kept: {unit}\n{LOG_LABEL}       {reason}")
            self.outcomes.append({"unit": unit, "built": False, "reason": reason, "seconds": 0.0,
                                  "built_at_utc": recorded["built_at_utc"], "run": recorded["run"]})
            return None
        self._emit(f"{LOG_LABEL} building: {unit}\n{LOG_LABEL}       {reason}")
        watch = Watch(self._table_versions, self._catalogs)
        # where the tables whose content is on record stand before the build, to tell afterwards
        # whether anything but this build wrote them since its earlier build
        content_before = {table: self._table_versions.version(table)[0]
                          for table in (json.loads(recorded["outputs"]).get("content", {}) if recorded else {})}
        started = time.monotonic()
        self._in_a_build = True
        try:
            with watching(watch):
                result = function(WatchedSession(spark, watch), *arguments, **keywords)
        finally:
            self._in_a_build = False
        seconds = time.monotonic() - started
        row = self._row(unit, parts, watch, seconds, unreadable, recorded, content_before)
        self._record.append(row)
        self._recorded[unit] = row
        self._content_index = None
        if row["not_reusable"]:
            # It may have written a table the watch did not see, and a version of that table read
            # before it (by an earlier decision, or by the estimate of run_forecast.py) would keep
            # a later build wrongly. Reading the versions again can only build more, never less.
            self._table_versions.forget_all()
            self._emit(f"{LOG_LABEL}       recorded as not reusable: {row['not_reusable']}")
        outputs = json.loads(row["outputs"])
        for table, content in sorted(outputs.get("content", {}).items()):
            if content["since"] != outputs["tables"][table]:
                self._emit(f"{LOG_LABEL}       {table} holds the same content as since version {content['since']}: "
                           "a build that read it since then is not built again for it")
            else:
                self._emit(f"{LOG_LABEL}       {table} holds new content, or its content is on record for the first time")
        for table, other in self._also_written_by(unit, row):
            self._emit(f"{LOG_LABEL}       note: {table} is also written by {other}; each build of one makes the other build again")
        self.outcomes.append({"unit": unit, "built": True, "reason": reason, "seconds": seconds,
                              "built_at_utc": row["built_at_utc"], "run": self._run_label})
        return result

    @contextlib.contextmanager
    def calling_through(self, functions):
        """For the length of the block every function of `functions` is called through
        call(), wherever a loaded module of this project holds it under any name. The
        staging files call one another's run() directly, so the driver wraps them here
        instead of at each call."""
        stand_ins = {}
        for function in functions:
            def stand_in(spark, *arguments, _function=function, **keywords):
                return self.call(_function, spark, *arguments, **keywords)
            functools.update_wrapper(stand_in, function)
            setattr(stand_in, REUSE_ORIGINAL, function)
            stand_ins[id(function)] = stand_in
        replaced = []
        if self.enabled:
            for module in list(sys.modules.values()):
                if not self._code_reader.is_local(getattr(module, "__file__", None)):
                    continue
                for name, value in list(vars(module).items()):
                    if isinstance(value, types.FunctionType) and id(value) in stand_ins:
                        setattr(module, name, stand_ins[id(value)])
                        replaced.append((module, name, value))
        try:
            yield
        finally:
            for module, name, value in replaced:
                setattr(module, name, value)

    def mark(self):
        """Remember where the list of outcomes stands (the driver calls this when a timed step opens)."""
        self._mark = len(self.outcomes)

    def units_since_mark(self):
        """code_files_of() the builds decided since mark(), kept or built. Read only."""
        return self.code_files_of(self.outcomes[self._mark:])

    def code_files_of(self, outcomes):
        """{unit: {file: hash}} for the builds of `outcomes` (entries of self.outcomes): each
        build's name on the record, with the hash, as the file is now, of each file of this
        project that holds a part of its code. A build with no row on the record (reuse is off,
        or its code could not be read) is left out. Read only; it is what the step map of
        run_forecast.py keeps."""
        hashes, found = {}, {}
        for outcome in outcomes:
            row = (self._recorded or {}).get(outcome["unit"])
            if row is None:
                continue
            files = {part.split(".py:")[0] + ".py" for part in json.loads(row["parts"]) if ".py:" in part}
            for file in files - set(hashes):
                hashes[file] = file_hash(os.path.join(self._code_root, file))
            found[outcome["unit"]] = {file: hashes[file] for file in sorted(files)}
        return found

    def before_the_run(self):
        """What run_forecast.py reads before the first build, and nothing it can change the run
        with: the record as this run reads it (not read at all when reuse is off), the reader of
        the code, the two switches, the hash of a file of this project, and decide() on this
        run's own table versions, so no table's history is read twice."""
        if self.enabled and self._recorded is None:
            self._recorded = self._record.read()
        file_hash_of = lambda path: file_hash(os.path.join(self._code_root, path))   # noqa: E731
        return {"recorded": dict(self._recorded or {}), "code_reader": self._code_reader, "enabled": self.enabled,
                "force": self._force, "file_hash_of": file_hash_of,
                "decide": lambda recorded, parts: decide(
                    recorded, parts, self._table_versions.version, self._spark.catalog.tableExists, file_hash_of,
                    force=self._force, same_content_since=self._same_content_since)}

    def all_kept_since_mark(self):
        """Whether at least one build was decided since mark() and every one of them was kept."""
        since = self.outcomes[self._mark:]
        return bool(since) and not any(outcome["built"] for outcome in since)

    def print_summary(self):
        if not self.enabled:
            self._emit(f"{LOG_LABEL} off (REUSE_UNCHANGED is False): every build ran and none was recorded")
            return
        built = [outcome for outcome in self.outcomes if outcome["built"]]
        self._emit(f"{LOG_LABEL} {len(built)} built, {len(self.outcomes) - len(built)} kept; the record is {self._record.table}")
        for outcome in built:
            self._emit(f"{LOG_LABEL}   built: {outcome['unit']}\n{LOG_LABEL}          {outcome['reason']}")

    # -- the row a build leaves -----------------------------------------------

    def _same_content_since(self, table):
        """(version, since) when the record shows `table` holds at `version` the content it has
        held since version `since`; None when no build on record took its fingerprint, or when
        more than one call on record writes the table."""
        if self._content_index is None:
            writers, index = {}, {}
            for unit, row in self._recorded.items():
                outputs = json.loads(row["outputs"])
                for written, version in outputs["tables"].items():
                    writers.setdefault(written, set()).add(unit)
                    content = outputs.get("content", {}).get(written)
                    if content is not None and version is not None:
                        index[written] = (version, content["since"])
            self._content_index = {written: found for written, found in index.items() if len(writers[written]) == 1}
        return self._content_index.get(table)

    def _content(self, tables_written, recorded, content_before):
        """{table: {"fingerprint", "since"}} for the tables a build that cannot be kept just
        wrote. `since` is the version just written, or, when the fingerprint is the one its
        earlier build recorded and the table was not written in between, that build's `since`."""
        earlier_outputs = json.loads(recorded["outputs"]) if recorded else {}
        content = {}
        for table, version in tables_written.items():
            if version is None:
                continue
            fingerprint, _ = self._content_of(self._spark, table)
            if fingerprint is None:
                continue
            earlier = earlier_outputs.get("content", {}).get(table)
            unbroken = (earlier is not None and earlier["fingerprint"] == fingerprint
                        and content_before.get(table) is not None
                        and content_before[table] == earlier_outputs["tables"].get(table))
            content[table] = {"fingerprint": fingerprint, "since": earlier["since"] if unbroken else version}
        return content

    def _row(self, unit, parts, watch, seconds, unreadable, recorded=None, content_before=None):
        """The record row of a build that just ran, from what was watched."""
        why_not = [unreadable] if unreadable else []
        why_not += watch.not_followed
        tables_read = {}
        for table, (version, why) in sorted(watch.tables_read.items()):
            if table in watch.tables_written:
                why_not.append(f"it reads {table} and then writes it")
            if version is None:
                why_not.append(why)
            tables_read[table] = version
        tables_written = {}
        for table in sorted(watch.tables_written):
            self._table_versions.forget(table)
            version, why = self._table_versions.version(table)
            if version is None:
                why_not.append(why)
            tables_written[table] = version
        files_written = self._project_files(watch.files_written)
        files_read = {path: digest for path, digest in self._project_files(watch.files_read - watch.files_written).items()}
        if not tables_written and not files_written:
            why_not.append("it wrote no table and no file of this project that the record can check")
        outputs = {"tables": tables_written, "files": files_written}
        if why_not and tables_written:
            # a build that cannot be kept: record what its tables hold, so their readers can be
            outputs["content"] = self._content(tables_written, recorded, content_before or {})
        return {
            "unit": unit, "parts": json.dumps(parts, sort_keys=True),
            "inputs": json.dumps({"tables": tables_read, "files": files_read}, sort_keys=True),
            "outputs": json.dumps(outputs, sort_keys=True),
            "built_at_utc": self._now().isoformat(timespec="seconds"), "run": self._run_label,
            "seconds": float(seconds), "not_reusable": "; ".join(dict.fromkeys(why_not)),
        }

    def _also_written_by(self, unit, row):
        """(table, other call) for each table this build wrote that another call on record
        also writes. Two calls that write one table each see the other's write as a change."""
        found = []
        for table in json.loads(row["outputs"])["tables"]:
            for other, earlier in sorted(self._recorded.items()):
                if other != unit and table in json.loads(earlier["outputs"])["tables"]:
                    found.append((table, other))
        return found

    def _project_files(self, paths):
        """{path relative to the project: hash} for the files among `paths` that are inside the
        project and exist. A compiled file stands for its source file."""
        files = {}
        for path in sorted(paths):
            if path.endswith(".pyc"):
                try:
                    path = importlib.util.source_from_cache(path)
                except ValueError:
                    continue
            if not self._code_reader.is_local(path) or not os.path.isfile(path):
                continue
            digest = file_hash(path)
            if digest is not None:
                files[self._code_reader.relative(path)] = digest
        return files


def for_run(spark, code_root, catalog, run_label, emit=print):
    """The Reuse of a driver's run, on the record table of `catalog`, following the two switches."""
    data_staging = os.path.join(code_root, "data_staging")
    if data_staging not in sys.path:
        sys.path.insert(0, data_staging)
    from export_loop_user_records import latest_data_version
    record = RecordTable(spark, f"{catalog}.{RECORD_TABLE_NAME}")
    return Reuse(spark, code_root, record, latest_data_version, run_label, enabled=REUSE_UNCHANGED, force=FORCE_REBUILD,
                 emit=emit)
