from __future__ import annotations

import builtins
import collections
import copy
import datetime  # noqa
import functools
import inspect
import json
import keyword
import os
import re  # noqa
import subprocess
import typing  # noqa
import unicodedata
from pathlib import Path
from typing import *  # noqa
from urllib.request import urlopen

import click
import inflect
from jinja2 import Environment
from packaging import version

import coredis
import coredis.client
import coredis.commands._routing
from coredis._utils import b
from coredis.commands.constants import *  # noqa
from coredis.commands import Predicate
from coredis.globals import CACHEABLE_COMMANDS
from coredis.pool import ClusterConnectionPool, ConnectionPool  # noqa
from coredis.response.types import *  # noqa
from coredis.tokens import PureToken  # noqa
from coredis.typing import *  # noqa

MAX_SUPPORTED_VERSION = version.parse("8.999.999")
MIN_SUPPORTED_VERSION = version.parse("5.999.999")
DEFAULT_VERSION = "8.0.0"

MODULES = {
    "RedisJSON": {
        "repo": "https://github.com/RedisJSON/RedisJSON",
        "prefix": "json",
        "group": "json",
        "module": "RedisJSON",
    },
    "bloom": {
        "repo": "https://github.com/RedisBloom/RedisBloom",
        "prefix": "bf",
        "group": "bf",
        "module": "bf",
    },
    "cuckoo": {
        "repo": "https://github.com/RedisBloom/RedisBloom",
        "prefix": "cf",
        "group": "cf",
        "module": "bf",
    },
    "countmin": {
        "repo": "https://github.com/RedisBloom/RedisBloom",
        "prefix": "cms",
        "group": "cms",
        "module": "bf",
    },
    "topk": {
        "repo": "https://github.com/RedisBloom/RedisBloom",
        "prefix": "topk",
        "group": "topk",
        "module": "bf",
    },
    "tdigest": {
        "repo": "https://github.com/RedisBloom/RedisBloom",
        "prefix": "tdigest",
        "group": "tdigest",
        "module": "bf",
    },
    "timeseries": {
        "repo": "https://github.com/RedisTimeSeries/RedisTimeSeries/",
        "prefix": "ts",
        "group": "timeseries",
        "module": "timeseries",
    },
    "search": {
        "repo": "https://github.com/RediSearch/RediSearch/",
        "prefix": "ft",
        "group": "search",
        "module": "search",
    },
    "suggestion": {
        "repo": "https://github.com/RediSearch/RediSearch/",
        "prefix": "ft",
        "group": "suggestion",
        "module": "search",
    },
}

MAPPING = {"DEL": "delete"}
SKIP_SPEC = ["BITFIELD", "BITFIELD_RO"]
SKIP_COMMANDS = [
    "CLUSTER SYNCSLOTS",
    "REPLCONF",
    "PFDEBUG",
    "PFSELFTEST",
    "PSYNC",
    "RESTORE-ASKING",
    "SYNC",
    "XSETID",
]

REDIS_ARGUMENT_TYPE_MAPPING = {
    "array": Sequence,
    "simple-string": StringT,
    "bulk-string": StringT,
    "string": StringT,
    "pattern": StringT,
    "key": KeyT,
    "integer": int,
    "double": int | float,
    "unix-time": int | datetime.datetime,
    "pure-token": bool,
}
REDIS_RETURN_ARGUMENT_TYPE_MAPPING = {
    **REDIS_ARGUMENT_TYPE_MAPPING,
    **{
        "simple-string": AnyStr,
        "bulk-string": AnyStr,
        "string": AnyStr,
        "array": tuple,
        "double": int | float,
        "unix-time": "datetime.datetime",
        "pure-token": bool,
    },
}
REDIS_ARGUMENT_NAME_OVERRIDES = {
    "BITPOS": {"end_index_index_unit": "index_unit"},
    "BITCOUNT": {"index_index_unit": "index_unit"},
    "CLUSTER ADDSLOTSRANGE": {"start_slot_end_slot": "slots"},
    "CLUSTER DELSLOTSRANGE": {"start_slot_end_slot": "slots"},
    "CLIENT REPLY": {"on_off_skip": "mode"},
    "GEOSEARCH": {"bybox": "width", "byradius": "radius", "frommember": "member"},
    "GEOSEARCHSTORE": {"bybox": "width", "byradius": "radius", "frommember": "member"},
    "SORT": {"sorting": "alpha"},
    "SORT_RO": {"sorting": "alpha"},
    "SCRIPT FLUSH": {"async": "sync_type"},
    "HSETEX": {"fields": "field_values"},
    "XACKDEL": {"ids": "identifiers"},
    "ZADD": {"score_member": "member_score"},
    "ZRANGE": {"start": "min", "stop": "max"},
}
REDIS_ARGUMENT_TYPE_OVERRIDES = {
    "CLIENT KILL": {"skipme": bool},
    "COMMAND GETKEYS": {"arguments": RedisValueT},
    "COMMAND GETKEYSANDFLAGS": {"arguments": RedisValueT},
    "FUNCTION RESTORE": {"serialized_value": bytes},
    "MSET": {"key_values": dict[KeyT, RedisValueT]},
    "MSETNX": {"key_values": dict[KeyT, RedisValueT]},
    "HMSET": {"field_values": dict[StringT, RedisValueT]},
    "HSET": {"field_values": dict[StringT, RedisValueT]},
    "MIGRATE": {"port": int},
    "RESTORE": {
        "serialized_value": bytes,
        "ttl": int | datetime.timedelta | datetime.datetime,
    },
    "SORT": {"gets": KeyT},
    "SORT_RO": {"gets": KeyT},
    "XADD": {"field_values": dict[StringT, RedisValueT], "threshold": int | None},
    "XAUTOCLAIM": {"min_idle_time": int | datetime.timedelta},
    "XCLAIM": {
        "min_idle_time": int | datetime.timedelta,
        "ms": int | datetime.timedelta | None,
    },
    "XREAD": {"streams": Mapping[RedisValueT, RedisValueT]},
    "XREADGROUP": {"streams": Mapping[RedisValueT, RedisValueT]},
    "XTRIM": {"threshold": int},
    "ZADD": {"member_scores": dict[StringT, float]},
    "ZCOUNT": {"min": RedisValueT | float, "max": RedisValueT | float},
    "ZMOVE": {"score-min": RedisValueT, "score-max": RedisValueT},
    "ZREVRANGE": {"min": int | RedisValueT, "max": int | RedisValueT},
    "ZRANGE": {"start": int | RedisValueT, "stop": int | RedisValueT},
    "ZRANGESTORE": {"min": int | RedisValueT, "max": int | RedisValueT},
}
IGNORED_ARGUMENTS = {
    "FCALL": ["numkeys"],
    "FCALL_RO": ["numkeys"],
    "LMPOP": ["numkeys"],
    "BLMPOP": ["numkeys"],
    "BZMPOP": ["numkeys"],
    "EVAL": ["numkeys"],
    "EVAL_RO": ["numkeys"],
    "EVALSHA": ["numkeys"],
    "EVALSHA_RO": ["numkeys"],
    "MIGRATE": ["key-selector"],
    "SINTERCARD": ["numkeys"],
    "ZDIFF": ["numkeys"],
    "ZDIFFSTORE": ["numkeys"],
    "ZINTER": ["numkeys"],
    "ZINTERCARD": ["numkeys"],
    "ZINTERSTORE": ["numkeys"],
    "ZMPOP": ["numkeys"],
    "ZUNION": ["numkeys"],
    "ZUNIONSTORE": ["numkeys"],
    "XADD": ["id-selector"],
    "XGROUP CREATE": ["new_id"],
    "XGROUP SETID": ["new_id"],
    "TS.MGET": ["filterExpr"],
    "TS.RANGE": ["filterExpr"],
    "TS.REVRANGE": ["filterExpr"],
    "TS.MRANGE": ["filterExpr"],
    "TS.MREVRANGE": ["filterExpr"],
}
REDIS_RETURN_OVERRIDES = {
    "BITRANGEINTARRAY": tuple[int, ...],
    "BLESS CLEAR": bool,
    "BLESS GET": tuple[AnyStr, ...],
    "BLESS SCAN": tuple[int, tuple[AnyStr, ...]],
    "BLESS SET": bool,
    "BZMOVE": ScoredMembers | None,
    "SADDEX": bool,
    "SEXPIRE": tuple[int, ...],
    "SEXPIREAT": tuple[int, ...],
    "SEXPIRETIME": tuple[int, ...],
    "SPERSIST": tuple[int, ...],
    "SPEXPIRE": tuple[int, ...],
    "SPEXPIREAT": tuple[int, ...],
    "SPEXPIRETIME": tuple[int, ...],
    "SPTTL": tuple[int, ...],
    "STTL": tuple[int, ...],
    "ZMOVE": ScoredMembers | None,
    "ZMOVEMEMBER": ScoredMembers | None,
    "ACL USERS": tuple[AnyStr, ...],
    "ACL GETUSER": dict[AnyStr, list[AnyStr]],
    "ACL LIST": tuple[AnyStr, ...],
    "ACL LOG": bool | tuple[dict[AnyStr, AnyStr], ...],
    "BZPOPMAX": tuple[AnyStr, AnyStr, float] | None,
    "BZPOPMIN": tuple[AnyStr, AnyStr, float] | None,
    "BZMPOP": tuple[AnyStr, ScoredMembers] | None,
    "CLIENT LIST": tuple[ClientInfo, ...],
    "CLIENT INFO": ClientInfo,
    "CLUSTER BUMPEPOCH": AnyStr,
    "CLUSTER INFO": dict[str, str],
    "CLUSTER LINKS": list[dict[AnyStr, ResponseType]],
    "CLUSTER NODES": list[ClusterNodeDetail],
    "CLUSTER REPLICAS": list[ClusterNodeDetail],
    "CLUSTER SHARDS": list[dict[AnyStr, list[RedisValueT] | Mapping[AnyStr, RedisValueT]]],
    "CLUSTER SLAVES": list[ClusterNodeDetail],
    "CLUSTER SLOTS": dict[tuple[int, int], tuple[ClusterNode, ...]],
    "COMMAND": dict[str, Command],
    "COMMAND DOCS": dict[AnyStr, dict],
    "COMMAND GETKEYSANDFLAGS": dict[AnyStr, set[AnyStr]],
    "COMMAND INFO": dict[str, Command],
    "COMMAND LIST": set[AnyStr],
    "CONFIG GET": dict[AnyStr, AnyStr],
    "DUMP": bytes,
    "EXPIRETIME": "datetime.datetime",
    "EVAL": ResponseType,
    "EVAL_RO": ResponseType,
    "EVALSHA": ResponseType,
    "EVALSHA_RO": ResponseType,
    "FCALL": ResponseType,
    "FCALL_RO": ResponseType,
    "FUNCTION DUMP": bytes,
    "FUNCTION LOAD": AnyStr,
    "FUNCTION STATS": dict[AnyStr, AnyStr | dict[AnyStr, dict[AnyStr, ResponsePrimitive]]],
    "FUNCTION LIST": dict[str, LibraryDefinition],
    "GEODIST": float | None,
    "GEOPOS": tuple[GeoCoordinates | None, ...],
    "GEOSEARCH": int | tuple[AnyStr | GeoSearchResult, ...],
    "GEORADIUSBYMEMBER": int | tuple[AnyStr | GeoSearchResult, ...],
    "GEORADIUS": int | tuple[AnyStr | GeoSearchResult, ...],
    "HELLO": dict[AnyStr, AnyStr],
    "HINCRBYFLOAT": float,
    "HRANDFIELD": AnyStr | tuple[AnyStr, ...] | dict[AnyStr, AnyStr],
    "HMGET": tuple[AnyStr | None, ...],
    "HSCAN": tuple[int, dict[AnyStr, AnyStr]],
    "INCRBYFLOAT": float,
    "INFO": dict[str, ResponseType],
    "KEYS": "set[AnyStr]",
    "LASTSAVE": "datetime.datetime",
    "LATENCY LATEST": dict[AnyStr, tuple[int, int, int]],
    "LATENCY HISTOGRAM": dict[AnyStr, dict[AnyStr, Any]],
    "LCS": AnyStr | int | LCSResult,
    "LPOS": int | list[int] | None,
    "MEMORY STATS": dict[AnyStr, AnyStr | int | float],
    "MGET": tuple[AnyStr | None, ...],
    "MODULE LIST": tuple[dict, ...],
    "PING": AnyStr,
    "PFADD": bool,
    "PSETEX": bool,
    "PEXPIRETIME": "datetime.datetime",
    "PUBSUB NUMSUB": OrderedDict[AnyStr, int],
    "RPOPLPUSH": AnyStr | None,
    "RESET": None,
    "ROLE": RoleInfo,
    "SCAN": tuple[int, tuple[AnyStr, ...]],
    "SMISMEMBER": tuple[bool, ...],
    "SCRIPT EXISTS": tuple[bool, ...],
    "SLOWLOG GET": tuple[SlowLogInfo, ...],
    "SSCAN": tuple[int, set[AnyStr]],
    "TIME": "datetime.datetime",
    "TYPE": AnyStr | None,
    "XCLAIM": tuple[AnyStr, ...] | tuple[StreamEntry, ...],
    "XAUTOCLAIM": (
        tuple[AnyStr, tuple[AnyStr, ...]]
        | tuple[AnyStr, tuple[StreamEntry, ...], tuple[AnyStr, ...]],
    ),
    "XGROUP CREATECONSUMER": bool,
    "XINFO GROUPS": tuple[dict[AnyStr, AnyStr], ...],
    "XINFO CONSUMERS": tuple[dict[AnyStr, AnyStr], ...],
    "XINFO STREAM": StreamInfo,
    "XPENDING": tuple[StreamPendingExt, ...] | StreamPending,
    "XRANGE": tuple[StreamEntry, ...],
    "XREVRANGE": tuple[StreamEntry, ...],
    "XREADGROUP": dict[AnyStr, tuple[StreamEntry, ...]] | None,
    "XREAD": dict[AnyStr, tuple[StreamEntry, ...]] | None,
    "ZDIFF": tuple[AnyStr | ScoredMember, ...],
    "ZINTER": tuple[AnyStr | ScoredMember, ...],
    "ZMPOP": tuple[AnyStr, ScoredMembers] | None,
    "ZPOPMAX": ScoredMember | ScoredMembers,
    "ZPOPMIN": ScoredMember | ScoredMembers,
    "ZRANDMEMBER": AnyStr | list[AnyStr] | ScoredMembers | None,
    "ZRANGE": tuple[AnyStr | ScoredMember, ...],
    "ZRANGEBYSCORE": tuple[AnyStr | ScoredMember, ...],
    "ZREVRANGEBYSCORE": tuple[AnyStr | ScoredMember, ...],
    "ZREVRANGE": tuple[AnyStr | ScoredMember, ...],
    "ZRANK": int | tuple[int, float] | None,
    "ZREVRANK": int | tuple[int, float] | None,
    "ZUNION": tuple[AnyStr | ScoredMember, ...],
    "ZSCAN": tuple[int, ScoredMembers],
    "ZSCORE": float | None,
}
RESPONSE_CALLBACKS = {
    int: "IntCallback()",
    bool: "BoolCallback()",
    float: "FloatCallback()",
    tuple[int, ...]: "TupleCallback[int]()",
    tuple[AnyStr, ...]: "TupleCallback[AnyStr]()",
    tuple[int, tuple[AnyStr, ...]]: "ScanCallback[AnyStr]()",
    ScoredMembers | None: "ZSetScorePairCallback[AnyStr](withscores=True)",
}
TOKEN_PARAMETERS = {"NO-EVICT": "flag"}
ARGUMENT_DEFAULTS = {
    "HSCAN": {"cursor": 0},
    "SCAN": {"cursor": 0},
    "SSCAN": {"cursor": 0},
    "ZSCAN": {"cursor": 0},
}
ARGUMENT_DEFAULTS_NON_OPTIONAL = {
    "KEYS": {"pattern": "*"},
}
ARGUMENT_OPTIONALITY = {
    "EVAL_RO": {"key": True, "arg": True},
    "EVALSHA_RO": {"key": True, "arg": True},
    "FCALL": {"key": True, "arg": True},
    "FCALL_RO": {"key": True, "arg": True},
    "HSCAN": {"cursor": True},
    "MIGRATE": {"keys": False},
    "SLAVEOF": {"host": True, "port": True},
    "REPLICAOF": {"host": True, "port": True},
    "SCAN": {"cursor": True},
    "SSCAN": {"cursor": True},
    "XADD": {"id_or_auto": True},
    "XRANGE": {"start": True, "end": True},
    "XREVRANGE": {"start": True, "end": True},
    "ZSCAN": {"cursor": True},
}
ARGUMENT_VARIADICITY = {"SORT": {"gets": False}, "SORT_RO": {"gets": False}}
REDIS_ARGUMENT_FORCED_ORDER = {
    "SETEX": ["key", "value", "seconds"],
    "ZINCRBY": ["key", "member", "increment"],
    "EVALSHA": ["sha1", "keys", "args"],
    "EVALSHA_RO": ["sha1", "keys", "args"],
    "EVAL": ["script", "keys", "args"],
    "EVAL_RO": ["script", "keys", "args"],
    "CLIENT KILL": [
        "ip_port",
        "identifier",
        "type_",
        "user",
        "addr",
        "laddr",
        "skipme",
    ],
    "CLIENT LIST": ["type", "identifiers"],
    "FCALL": ["function", "keys", "args"],
    "FCALL_RO": ["function", "keys", "args"],
}
REDIS_ARGUMENT_FORCED = {
    "COMMAND GETKEYS": [
        {"name": "arguments", "type": "bulk-string", "multiple": True},
    ],
    "COMMAND GETKEYSANDFLAGS": [
        {"name": "arguments", "type": "bulk-string", "multiple": True},
    ],
}
READONLY_OVERRIDES = {"TOUCH": False}
BLOCK_ARGUMENT_FORCED_ORDER = {"ZADD": {"member_scores": ["member", "score"]}}
STD_GROUPS = [
    "array",
    "generic",
    "string",
    "bitmap",
    "hash",
    "list",
    "set",
    "sorted-set",
    "hyperloglog",
    "geo",
    "stream",
    "scripting",
    "pubsub",
    "transactions",
    "vector_set",
]
VERSIONADDED_DOC = re.compile(r"(.. versionadded:: ([\d\.]+))", re.DOTALL)
VERSIONCHANGED_DOC = re.compile(r"(.. versionchanged:: ([\d\.]+))", re.DOTALL)

ROUTE_MAPPING = {
    "all_nodes": NodeFlag.ALL,
    "all_shards": NodeFlag.PRIMARIES,
}

MERGE_MAPPING = {
    "one_succeeded": ["first response", "the first response that is not an error"],
    "all_succeeded": [
        "success if all shards responded ``True``",
        "the response from any shard if all responses are consistent",
    ],
    "agg_logical_and": ["the logical AND of all responses"],
    "agg_logical_or": ["the logical OR of all responses"],
    "agg_sum": ["the sum of results"],
}

inflection_engine = inflect.engine()


def format_file_in_place(path: str) -> None:
    subprocess.check_output(["uv", "run", "ruff", "check", "--select", "I", "--fix", path])
    subprocess.check_output(["uv", "run", "ruff", "format", path])


def command_enum(command_name) -> str:
    return "CommandName." + command_name.upper().replace(" ", "_").replace("-", "_")


def sanitized_rendered_type(rendered_type) -> str:
    v = re.sub("<class '(.*?)'>", "\\1", rendered_type)
    v = re.sub("<PureToken.(.*?): b'(.*?)'>", "PureToken.\\1", v)
    v = v.replace("~str", "str")
    v = v.replace("~AnyStr", "AnyStr")
    v = re.sub(r"typing\.(.*?)", "\\1", v)
    v = v.replace("Ellipsis", "...")
    v = v.replace("coredis.response.types.", "")
    v = v.replace("coredis.pool.", "")
    return v


def render_annotation(annotation):
    if not annotation:
        return "None"

    if isinstance(annotation, type) and not hasattr(annotation, "__args__"):
        if not annotation.__name__ == "NoneType":
            return annotation.__name__

        if not annotation.__name__ == "Ellipsis":
            return None
    else:
        if hasattr(annotation, "__name__"):
            if hasattr(annotation, "__args__"):
                if annotation.__name__ == "Union":
                    args = list(annotation.__args__)
                    none_seen = False
                    for a in annotation.__args__:
                        if getattr(a, "__name__", "NotNoneType") == "NoneType":
                            args.remove(a)
                            none_seen = True
                        if getattr(a, "__name__", "NotEllipsis") == "Ellipsis":
                            args.remove(a)

                    if none_seen:
                        if len(args) > 1:
                            return sanitized_rendered_type(f"{Union[tuple(args)]} | None")
                        else:
                            return sanitized_rendered_type(f"{args[0]} | None")

                else:
                    sub_annotations = [render_annotation(arg) for arg in annotation.__args__]
                    sub = ", ".join([k for k in sub_annotations if k])

                    return sanitized_rendered_type(f"{annotation.__name__}[{sub}]")
        return sanitized_rendered_type(str(annotation))


def version_changed_from_doc(doc):
    if not doc:
        return
    v = VERSIONCHANGED_DOC.findall(doc)

    if v:
        return version.parse(v[0][1])


def version_added_from_doc(doc):
    if not doc:
        return
    v = VERSIONADDED_DOC.findall(doc)

    if v:
        return version.parse(v[0][1])


@functools.lru_cache
def get_commands(name: str = "commands.json"):
    cur_dir = os.path.split(__file__)[0]
    return json.loads(open(os.path.join(cur_dir, name)).read())


class TokenDefault(str):
    def __repr__(self):
        return str(self)


def sanitize_parameter(p, eval_forward_annotations=True):
    if isinstance(p.annotation, str) and p.annotation.startswith(
        ("Literal[PureToken.", "Parameters[", "KeyT")
    ):
        return str(p).replace(repr(p.annotation), p.annotation)
    if isinstance(p.annotation, str) and eval_forward_annotations:
        p = p.replace(annotation=eval(p.annotation))

    v = sanitized_rendered_type(str(p))
    if (
        hasattr(p, "annotation")
        and p.annotation != inspect._empty
        and hasattr(p.annotation, "__args__")
    ):
        annotation_args = p.annotation.__args__
        if any(getattr(a, "__name__", "NotNoneType") == "NoneType" for a in annotation_args):
            new_args = [
                a for a in annotation_args if getattr(a, "__name__", "NotNoneType") != "NoneType"
            ]
            if len(new_args) == 1:
                v = re.sub(r"Union\[([\w,\s\[\]\.]+), NoneType\]", "\\1 | None", v)
            else:
                v = re.sub(r"Union\[([\w,\s\[\]\.]+), NoneType\]", "Union[\\1] | None", v)
    return v


def render_signature(
    signature, eval_forward_annotations=False, skip_defaults=False, with_return=True
):
    params = []
    for n, p in signature.parameters.items():
        if skip_defaults and p.default is not inspect._empty:
            p = p.replace(default=Ellipsis)
        params.append(sanitize_parameter(p, eval_forward_annotations))
    if with_return and signature.return_annotation != inspect._empty:
        return f"({', '.join(params)}) -> {render_annotation(signature.return_annotation)}"
    else:
        return f"({', '.join(params)})"


def compare_signatures(s1, s2, eval_forward_annotations=True, with_return=True):
    return render_signature(
        s1, eval_forward_annotations, with_return=with_return
    ) == render_signature(s2, eval_forward_annotations, with_return=with_return)


def get_token_mapping():
    pure_token_mapping = collections.OrderedDict()
    prefix_token_mapping = collections.OrderedDict()

    for name in ["commands", *MODULES.keys()]:
        commands = get_commands(name + ".json")
        for command, details in commands.items():
            if name in MODULES and not details["group"] == MODULES[name]["group"]:
                continue
            elif version.parse(details["since"] or DEFAULT_VERSION) > MAX_SUPPORTED_VERSION:
                continue

            def _extract_pure_tokens(obj):
                tokens = []
                if args := obj.get("arguments"):
                    for arg in args:
                        if arg.get("type", None) == "pure-token":
                            tokens.append(
                                (
                                    sanitized(
                                        arg["name"].replace("-token", ""),
                                        ignore_reserved_words=True,
                                    ),
                                    arg["token"].upper(),
                                )
                            )

                        if arg.get("arguments", None):
                            tokens.extend(_extract_pure_tokens(arg))

                return tokens

            def _extract_prefix_tokens(obj):
                tokens = []

                if args := obj.get("arguments"):
                    for arg in args:
                        if arg.get("type", None) != "pure-token" and arg.get("token"):
                            tokens.append(
                                (
                                    sanitized(arg["token"], ignore_reserved_words=True),
                                    arg["token"].upper(),
                                )
                            )

                        if arg.get("arguments", None):
                            tokens.extend(_extract_prefix_tokens(arg))

                return tokens

            for token in sorted(_extract_pure_tokens(details), key=lambda token: token[0]):
                pure_token_mapping.setdefault(token, set()).add(command)
            for token in sorted(_extract_prefix_tokens(details), key=lambda token: token[0]):
                prefix_token_mapping.setdefault(token, set()).add(command)
    return pure_token_mapping, prefix_token_mapping


def read_command_docs(command, group, module=None):
    return Any, ""


@functools.lru_cache
def get_official_commands(group=None, include_skipped=False):
    response = get_commands()
    by_group = {}
    [
        by_group.setdefault(command["group"], []).append({**command, **{"name": name}})
        for name, command in response.items()
        if (
            version.parse(command.get("since") or DEFAULT_VERSION) < MAX_SUPPORTED_VERSION
            or include_skipped
        )
        and name not in SKIP_COMMANDS
        and not command.get("module")
    ]
    return by_group if not group else by_group.get(group)


@functools.lru_cache
def get_module_commands(module: str):
    response = get_commands(module + ".json")
    by_module = {}
    [
        by_module.setdefault(command["group"], []).append(
            {**command, **{"name": name, "module": MODULES[module]["module"]}}
        )
        for name, command in response.items()
        if command["group"] == MODULES[module]["group"]
    ]
    return by_module


def find_method(kls, command_name):
    members = inspect.getmembers(kls)
    mapping = {k[0]: k[1] for k in members if inspect.ismethod(k[1]) or inspect.isfunction(k[1])}

    return mapping.get(command_name)


def compare_methods(l, r):
    _l = l
    wrapped = getattr(l, "__wrapped__", None)

    while wrapped:
        _l = _l.__wrapped__
        wrapped = getattr(_l, "__wrapped__", None)
    _r = r
    wrapped = getattr(r, "__wrapped__", None)

    while wrapped:
        _r = _r.__wrapped__
        wrapped = getattr(_r, "__wrapped__", None)

    return _l == _r


def redis_command_link(command):
    return f"`{command} <https://redis.io/commands/{command.lower().replace(' ', '-')}>`_"


def skip_command(command):
    if (
        command["name"].find(" HELP") >= 0
        or command["summary"]
        and command["summary"].find("container for") >= 0
    ):
        return True

    return False


def is_deprecated(command, kls):
    if command.get("deprecated_since"):
        replacement = command.get("replaced_by", "")
        replacement = re.sub("`(.*?)`", "``\\1``", replacement)
        replacement_tokens = [k for k in re.findall("(``(.*?)``)", replacement)]
        replacement_string = {}
        all_commands = get_commands()

        for token in replacement_tokens:
            if token[1] in all_commands:
                replacement_string[token[0]] = (
                    f":meth:`~coredis.{kls.__name__}.{sanitized(token[1], None, ignore_reserved_words=True)}`"
                )
            else:
                replacement_string[token[1]] = sanitized(token[1], None, ignore_reserved_words=True)
        for token, mapped in replacement_string.items():
            replacement = replacement.replace(token, mapped)

        return version.parse(command["deprecated_since"]), replacement
    else:
        return [None, None]


def sanitized(x, command=None, ignore_reserved_words=False):
    if x and not x[0].isalpha() and x[0] == x:
        return sanitized(unicodedata.name(x))
    cleansed_name = (
        x.lower().strip().replace("-", "_").replace(":", "_").replace(" ", "_").replace(".", "_")
    )
    cleansed_name = re.sub(r"[!=><\(\),]", "_", cleansed_name)
    if command:
        override = REDIS_ARGUMENT_NAME_OVERRIDES.get(command["name"], {}).get(cleansed_name)

        if override:
            cleansed_name = override

    if cleansed_name == "id":
        return "identifier"

    if not ignore_reserved_words and (
        hasattr(builtins, cleansed_name) or keyword.iskeyword(cleansed_name)
    ):
        cleansed_name = cleansed_name + "_"

    return cleansed_name


def skip_arg(argument, command):
    arg_version = argument.get("since")

    if arg_version and version.parse(arg_version) > MAX_SUPPORTED_VERSION:
        return True

    if argument["name"] in IGNORED_ARGUMENTS.get(command["name"], []):
        return True

    return False


def relevant_min_version(v, min=True):
    if not v:
        return False

    if min:
        return version.parse(v) > MIN_SUPPORTED_VERSION
    else:
        return version.parse(v) <= MAX_SUPPORTED_VERSION


def get_type(arg, command):
    inferred_type = REDIS_ARGUMENT_TYPE_MAPPING.get(arg["type"], Any)
    sanitized_name = sanitized(arg["name"])
    command_arg_overrides = REDIS_ARGUMENT_TYPE_OVERRIDES.get(command["name"], {})

    if arg_type_override := command_arg_overrides.get(
        arg["name"], command_arg_overrides.get(sanitized_name)
    ):
        return arg_type_override

    if arg["name"] in ["seconds", "milliseconds"] and inferred_type == int:
        return int | datetime.timedelta

    if arg["name"] == "yes/no" and inferred_type in [StringT, RedisValueT]:
        return bool

    if (
        arg["name"]
        in [
            "value",
            "element",
            "pivot",
            "member",
            "id",
            "min",
            "max",
            "start",
            "end",
            "argument",
            "arg",
            "port",
        ]
        and inferred_type == StringT
    ):
        return RedisValueT

    return inferred_type


def get_type_annotation(arg, command, parent=None, default=None):
    if arg["type"] == "oneof" and all(k["type"] == "pure-token" for k in arg["arguments"]):
        tokens = [pure_token(s) for s in arg["arguments"]]
        literal_type = f"Literal[{', '.join(sorted(tokens))}]"

        if (
            arg.get("optional")
            and default is None
            or (parent and (parent.get("optional") or parent.get("partof") == "oneof"))
        ):
            return f"{literal_type} | None"

        return literal_type
    else:
        return get_type(arg, command)


def get_argument(
    arg,
    parent,
    command,
    arg_type=inspect.Parameter.KEYWORD_ONLY,
    multiple=False,
    num_multiples=0,
):
    if skip_arg(arg, command):
        return [[], [], {}]
    min_version = arg.get("since", None)

    param_list = []
    decorators = []
    meta_mapping = {}

    children = arg.get("arguments", [])
    if arg["type"] == "pure-token" and arg.get("token") in TOKEN_PARAMETERS:
        token = pure_token(arg)
        param_list.append(
            inspect.Parameter(
                TOKEN_PARAMETERS[arg["token"]],
                arg_type,
                annotation=f"Literal[{token}]",
                default=TokenDefault(token),
            )
        )
    elif arg["type"] == "block":
        if (
            len(children) == 2
            and children[0]["type"] == "integer"
            and children[0]["name"].startswith(("num", "count"))
            and children[1].get("multiple")
        ):
            name = sanitized(arg["name"], command)
            repeated = children[1]
            if repeated["type"] == "block":
                fields = repeated["arguments"]
                if len(fields) == 2 and fields[0]["type"] == "string":
                    annotation = dict[get_type(fields[0], command), get_type(fields[1], command)]
                    arg["flatten"] = "dict_to_flat_list"
                else:
                    annotation = Parameters[tuple[tuple(get_type(f, command) for f in fields)]]
                    arg["flatten"] = "tuples_to_flat_list"
            else:
                annotation = f"Parameters[{render_annotation(get_type(repeated, command))}]"
            arg["counted"] = True
            extra = {}
            if is_arg_optional(arg, command, parent):
                extra["default"] = None
                annotation = (
                    f"{annotation} | None" if isinstance(annotation, str) else annotation | None
                )
            param_list.append(inspect.Parameter(name, arg_type, annotation=annotation, **extra))
        elif (
            parent
            and parent["type"] == "oneof"
            and len(children) > 1
            and children[0]["type"] == "pure-token"
            and all(
                c["type"] not in ("oneof", "block", "pure-token")
                and not c.get("optional")
                and not c.get("multiple")
                for c in children[1:]
            )
        ):
            name = sanitized(children[0]["name"], command)
            annotation = tuple[tuple(get_type(child, command) for child in children[1:])]
            arg["tuple_token"] = children[0]
            param_list.append(
                inspect.Parameter(name, arg_type, annotation=annotation | None, default=None)
            )
        elif arg.get("multiple") or all(c.get("multiple") for c in arg.get("arguments", [])):
            name = sanitized(arg["name"], command)
            if not inflection_engine.singular_noun(name) or name == "prefix":
                name = inflection_engine.plural(name)
            forced_order = BLOCK_ARGUMENT_FORCED_ORDER.get(command["name"], {}).get(name)
            if forced_order:
                child_args = sorted(arg["arguments"], key=lambda a: forced_order.index(a["name"]))
            else:
                child_args = arg["arguments"]
            child_types = [get_type(child, command) for child in child_args]

            for c in child_args:
                if relevant_min_version(c.get("since", None)):
                    meta_mapping.setdefault(c["name"], {})["version"] = c.get("since", None)

            if arg_type_override := REDIS_ARGUMENT_TYPE_OVERRIDES.get(command["name"], {}).get(
                name
            ):
                annotation = arg_type_override
            else:
                if len(child_types) == 1:
                    annotation = Parameters[child_types[0]]
                elif len(child_types) == 2 and child_types[0] in [StringT, RedisValueT]:
                    annotation = dict[child_types[0], child_types[1]]
                else:
                    child_types_repr = ",".join(
                        [
                            "%s" % k if hasattr(k, "_name") else getattr(k, "__name__", str(k))
                            for k in child_types
                        ]
                    )
                    annotation = Parameters[eval(f"tuple[{child_types_repr}]")]

            extra = {}

            if (
                arg.get("optional")
                or (parent and parent.get("optional"))
                or (parent and parent.get("partof") == "oneof")
            ):
                extra["default"] = ARGUMENT_DEFAULTS.get(command["name"], {}).get(name)

                if extra.get("default") is None:
                    annotation = annotation | None
            param_list.append(inspect.Parameter(name, arg_type, annotation=annotation, **extra))

            if relevant_min_version(arg.get("since", None)):
                meta_mapping.setdefault(name, {})["version"] = arg.get("since", None)

        else:
            plist_d = []
            children = sorted(arg["arguments"], key=lambda v: int(v.get("optional") is True))
            for child in list(children):
                if child["type"] == "pure-token" and "optional" not in child:
                    children.remove(child)
                elif child["name"] == "count" and "token" in child:
                    children.remove(child)
            if len(children) == 1 and not arg.get("multiple"):
                a = children[0].copy()
                if parent:
                    a["name"] = parent["name"] + "_" + arg["name"]
                else:
                    a["name"] = arg["name"]

                plist_p, declist, vmap = get_argument(
                    a, parent, command, arg_type, a.get("multiple", False)
                )
                param_list.extend(plist_p)
                meta_mapping.update(vmap)
            if parent and parent.get("type") == "oneof":
                arg["partof"] = "oneof"
            for child in children:
                plist, declist, vmap = get_argument(
                    child, arg, command, arg_type, arg.get("multiple"), num_multiples
                )
                param_list.extend(plist)
                meta_mapping.update(vmap)
                if not child.get("optional"):
                    plist_d.extend(plist)

            if len(plist_d) > 1:
                mutually_inclusive_params = ",".join(["'%s'" % child.name for child in plist_d])
                decorators.append(f"@mutually_inclusive_parameters({mutually_inclusive_params})")

    elif arg["type"] == "oneof":
        extra_params = {}

        if all(child["type"] == "pure-token" for child in arg["arguments"]):
            if parent:
                syn_name = sanitized(f"{parent['name']}_{arg.get('name')}", command)
            else:
                syn_name = sanitized(f"{arg.get('token', arg.get('name'))}", command)

            if (
                arg.get("optional")
                or parent
                and parent.get("optional")
                or parent
                and parent.get("partof") == "oneof"
            ):
                extra_params["default"] = ARGUMENT_DEFAULTS.get(command["name"], {}).get(syn_name)
            param_list.append(
                inspect.Parameter(
                    syn_name,
                    arg_type,
                    annotation=get_type_annotation(
                        arg, command, parent, default=extra_params.get("default")
                    ),
                    **extra_params,
                )
            )

            if relevant_min_version(arg.get("since", None)):
                meta_mapping.setdefault(syn_name, {})["version"] = arg.get("since", None)
        else:
            plist_d = []

            for child in arg["arguments"]:
                plist, declist, vmap = get_argument(
                    child, arg, command, arg_type, multiple, num_multiples
                )
                decorators.extend(declist)
                param_list.extend(plist)
                plist_d.extend(plist)
                meta_mapping.update(vmap)

            if len(plist_d) > 1:
                mutually_exclusive_params = ",".join(["'%s'" % p.name for p in plist_d])
                required = "" if is_arg_optional(arg, command, parent) else ", required=True"
                decorators.append(
                    f"@mutually_exclusive_parameters({mutually_exclusive_params}{required})"
                )
    else:
        name = sanitized(
            (arg.get("token", arg["name"]) if not arg.get("type") == "pure-token" else arg["name"]),
            command,
        )
        type_annotation = get_type_annotation(
            arg,
            command,
            parent,
            default=ARGUMENT_DEFAULTS.get(command["name"], {}).get(name),
        )
        extra_params = {}

        if parent and (
            parent.get("optional")
            or parent.get("type") == "oneof"
            or parent.get("partof") == "oneof"
        ):
            type_annotation = type_annotation | None
            extra_params = {"default": None}

        if is_arg_optional(arg, command, parent) and not arg.get("multiple"):
            type_annotation = type_annotation | None
            extra_params = {"default": None}
        else:
            default = ARGUMENT_DEFAULTS_NON_OPTIONAL.get(command["name"], {}).get(name)

            if default is not None:
                extra_params["default"] = default
                arg_type = inspect.Parameter.KEYWORD_ONLY

        if multiple:
            name = inflection_engine.plural(name)

            if not inflection_engine.singular_noun(name):
                name = inflection_engine.plural(name)
            is_variadic = arg.get("optional") and num_multiples <= 1
            forced_variadicity = ARGUMENT_VARIADICITY.get(command["name"], {}).get(name, None)

            if forced_variadicity is not None:
                is_variadic = forced_variadicity

            if not is_variadic:
                if (default := ARGUMENT_DEFAULTS.get(command["name"], {}).get(name)) is not None:
                    type_annotation = Parameters[type_annotation]
                    extra_params["default"] = default
                elif is_arg_optional(arg, command, parent) and extra_params.get("default") is None:
                    type_annotation = Parameters[type_annotation] | None
                    extra_params["default"] = None
                else:
                    type_annotation = Parameters[type_annotation]
            else:
                arg_type = inspect.Parameter.VAR_POSITIONAL

        if "default" in extra_params:
            extra_params["default"] = ARGUMENT_DEFAULTS.get(command["name"], {}).get(
                name, extra_params.get("default")
            )

        if relevant_min_version(min_version):
            meta_mapping.setdefault(name, {})["version"] = min_version
        else:
            if parent:
                if relevant_min_version(parent.get("since", None)):
                    meta_mapping.setdefault(name, {})["version"] = parent.get("since")

        if not multiple:
            if parent and parent.get("token"):
                meta_mapping.setdefault(name, {}).update({"prefix_token": parent.get("token")})
        else:
            if arg.get("token"):
                meta_mapping.setdefault(name, {}).update({"prefix_token": arg.get("token")})

        if arg["type"] == "key":
            type_annotation = (
                "Parameters[KeyT]"
                if multiple and arg_type != inspect.Parameter.VAR_POSITIONAL
                else "KeyT"
            )
            if extra_params.get("default", inspect.Parameter.empty) is None:
                type_annotation += " | None"
        param_list.append(
            inspect.Parameter(name, arg_type, annotation=type_annotation, **extra_params)
        )

    arg["params"] = param_list
    return [param_list, decorators, meta_mapping]


def is_arg_optional(arg, command, parent=None):
    command_optionality = ARGUMENT_OPTIONALITY.get(command["name"], {})
    override = command_optionality.get(
        sanitized(arg.get("name", ""), command)
    ) or command_optionality.get(sanitized(arg.get("token", ""), command))

    if override is not None:
        return override

    return (
        arg.get("optional")
        or (parent and parent.get("optional"))
        or (parent and parent.get("partof") == "oneof")
    )


def pure_token(arg):
    name = sanitized(arg["name"].removesuffix("-token"), ignore_reserved_words=True)
    return f"PureToken.{name.upper()}"


def prefix_token(arg):
    name = sanitized(arg["token"], ignore_reserved_words=True).upper().replace("/", "_")
    return f"PrefixToken.{name}"


def scalar_value(arg):
    params = arg.get("params", [])
    if arg["type"] == "pure-token":
        if not params or not isinstance(params[0].default, TokenDefault):
            return pure_token(arg)
    name = params[0].name
    if arg["type"] == "key":
        return f"Key({name})"
    normalizer = {
        "seconds": "normalized_seconds",
        "milliseconds": "normalized_milliseconds",
        "unix-time-seconds": "normalized_time_seconds",
        "unix-time-milliseconds": "normalized_time_milliseconds",
    }.get(arg["name"])
    return f"{normalizer}({name})" if normalizer else name


def render_argument(arg, indent=""):
    params = arg.get("params", [])
    kind = arg["type"]
    children = arg.get("arguments", [])
    if kind == "oneof" and not all(c["type"] == "pure-token" for c in children):
        for child in children:
            yield from render_argument(child, indent)
        return
    if not params:
        if kind == "pure-token":
            yield f"{indent}command_arguments.append({scalar_value(arg)})"
        return

    param = params[0]
    name = param.name
    if param.default is None or param.kind == inspect.Parameter.VAR_POSITIONAL:
        check = name if kind == "pure-token" or arg.get("multiple") else f"{name} is not None"
        yield f"{indent}if {check}:"
        indent += "    "

    if kind == "pure-token":
        yield f"{indent}command_arguments.append({scalar_value(arg)})"
        return
    if arg.get("multiple_token"):
        yield f"{indent}for item in {name}:"
        yield f"{indent}    command_arguments.extend([{prefix_token(arg)}, item])"
        return
    if arg.get("token"):
        if kind != "block" and not arg.get("multiple"):
            yield f"{indent}command_arguments.extend([{prefix_token(arg)}, {scalar_value(arg)}])"
            return
        yield f"{indent}command_arguments.append({prefix_token(arg)})"
    if arg.get("counted"):
        if arg.get("flatten") != "dict_to_flat_list":
            yield f"{indent}_{name} = list({name})"
            name = f"_{name}"
        yield f"{indent}command_arguments.append(len({name}))"
        if flatten := arg.get("flatten"):
            name = f"{flatten}({name})"
        yield f"{indent}command_arguments.extend({name})"
    elif arg.get("tuple_token"):
        yield f"{indent}command_arguments.append({pure_token(arg['tuple_token'])})"
        yield f"{indent}command_arguments.extend({name})"
    elif kind == "block" and not arg.get("multiple"):
        for child in children:
            yield from render_argument(child, indent)
    elif arg.get("multiple"):
        if kind == "key":
            name = f"Key(item) for item in {name}"
        elif kind == "block":
            flatten = (
                "dict_to_flat_list"
                if get_origin(param.annotation) is dict
                else "tuples_to_flat_list"
            )
            name = f"{flatten}({name})"
        yield f"{indent}command_arguments.extend({name})"
    else:
        yield f"{indent}command_arguments.append({scalar_value(arg)})"


def render_request(method, module):
    command = method["command"]["name"]
    callback = RESPONSE_CALLBACKS.get(method["rec_signature"].return_annotation, "NoopCallback()")
    if command == "PSETEX":
        callback = "SimpleStringCallback()"
    fixed = []
    statements = []
    for arg, params in method["arg_mapping"].values():
        if not params and arg["type"] != "pure-token":
            continue
        if (
            not statements
            and arg["type"] not in ("block", "oneof")
            and not arg.get("multiple")
            and (not params or params[0].default is not None)
        ):
            if arg.get("token") and arg["type"] != "pure-token":
                fixed.append(prefix_token(arg))
            fixed.append(scalar_value(arg))
        else:
            statements.extend(render_argument(arg))
    if statements:
        statements.insert(0, f"command_arguments: CommandArgList = [{', '.join(fixed)}]")
        fixed = ["*command_arguments"]
    client = "self.client" if module else "self"
    args = [f"CommandName.{sanitized(command).upper()}", *fixed, f"callback={callback}"]
    statements.append(f"return {client}.create_request({', '.join(args)})")
    return "\n".join(statements)


def render_arguments(mapping):
    return "\n".join(line for arg, _ in mapping.values() for line in render_argument(arg))


def get_command_spec(command):
    arguments = copy.deepcopy(
        command.get("arguments", []) + REDIS_ARGUMENT_FORCED.get(command["name"], [])
    )
    initial_order = [(k["name"], k.get("token", "")) for k in arguments]
    mapping = {
        (a["name"], a["token"]): (a, [])
        for a in arguments
        if a["type"] == "pure-token"
        and a.get("token") not in TOKEN_PARAMETERS
        and not a.get("optional")
        and not a.get("multiple")
    }
    arguments = [a for a in arguments if (a["name"], a.get("token", "")) not in mapping]
    recommended_signature = []
    decorators = []
    forced_order = REDIS_ARGUMENT_FORCED_ORDER.get(command["name"], [])
    meta_mapping = {}
    arg_names = [k["name"] for k in arguments]
    history = command.get("history", [])
    extra_version_info = {}
    num_multiples = len([k for k in arguments if k.get("multiple")])
    for arg_name in arg_names:
        for version, entry in history:
            if "`%s`" % arg_name in entry and "added" in entry.lower():
                extra_version_info[arg_name] = version

    for k in arguments:
        version_added = extra_version_info.get(k["name"])

        if version_added and not k.get("since"):
            k["since"] = version_added

    for k in arguments:
        if not is_arg_optional(k, command) and not k.get("multiple"):
            plist, dlist, vmap = get_argument(
                k,
                None,
                command,
                inspect.Parameter.POSITIONAL_OR_KEYWORD,
                num_multiples=num_multiples,
            )
            mapping[(k["name"], k.get("token", ""))] = (k, plist)
            recommended_signature.extend(plist)
            decorators.extend(dlist)
            meta_mapping.update(vmap)

    for k in arguments:
        if not is_arg_optional(k, command) and k.get("multiple"):
            plist, dlist, vmap = get_argument(
                k,
                None,
                command,
                inspect.Parameter.POSITIONAL_OR_KEYWORD,
                True,
                num_multiples=num_multiples,
            )
            mapping[(k["name"], k.get("token", ""))] = (k, plist)
            recommended_signature.extend(plist)
            decorators.extend(dlist)
            meta_mapping.update(vmap)

    var_args = [k.name for k in recommended_signature if k.kind == inspect.Parameter.VAR_POSITIONAL]

    if forced_order:
        recommended_signature = sorted(
            recommended_signature,
            key=lambda r: (
                forced_order.index(r.name)
                if r.name in forced_order
                else recommended_signature.index(r)
            ),
        )

    if not var_args and not forced_order:
        recommended_signature = sorted(
            recommended_signature,
            key=lambda r: (
                -5
                if r.name in ["key", "keys"]
                else (
                    -4
                    if r.name in ["arg", "args"]
                    else (
                        -3
                        if r.name == "weights"
                        else (
                            -2
                            if r.name == "start" and "end" in arg_names
                            else (
                                -1
                                if r.name == "end" and "start" in arg_names
                                else recommended_signature.index(r)
                            )
                        )
                    )
                )
            ),
        )

        for idx, k in enumerate(recommended_signature):
            if k.name == "key":
                n = inspect.Parameter(
                    k.name,
                    inspect.Parameter.POSITIONAL_OR_KEYWORD,
                    default=k.default,
                    annotation=k.annotation,
                )
                recommended_signature.remove(k)
                recommended_signature.insert(idx, n)

    elif {"key"} & {r.name for r in recommended_signature} and not forced_order:
        new_recommended_signature = sorted(
            recommended_signature,
            key=lambda r: -1 if r.name in ["key"] else recommended_signature.index(r),
        )
        reordered = [k.name for k in new_recommended_signature] != [
            k.name for k in recommended_signature
        ]

        for idx, k in enumerate(new_recommended_signature):
            if reordered:
                if k.kind == inspect.Parameter.VAR_POSITIONAL:
                    n = inspect.Parameter(
                        k.name,
                        inspect.Parameter.KEYWORD_ONLY,
                        default=k.default,
                        annotation=Parameters[k.annotation],
                    )
                    new_recommended_signature.remove(k)
                    new_recommended_signature.insert(idx, n)

            if k.name == "key":
                n = inspect.Parameter(
                    k.name,
                    inspect.Parameter.POSITIONAL_OR_KEYWORD,
                    default=k.default,
                    annotation=k.annotation,
                )
                new_recommended_signature.remove(k)
                new_recommended_signature.insert(idx, n)
            recommended_signature = new_recommended_signature

    for k in sorted(arguments, key=lambda r: -1 if r["type"] == "oneof" else 0):
        if is_arg_optional(k, command) and k.get("multiple"):
            plist, dlist, vmap = get_argument(
                k,
                None,
                command,
                inspect.Parameter.KEYWORD_ONLY,
                True,
                num_multiples=num_multiples,
            )
            mapping[(k["name"], k.get("token", ""))] = (k, plist)
            recommended_signature.extend(plist)
            decorators.extend(dlist)
            meta_mapping.update(vmap)

    remaining = [k for k in arguments if is_arg_optional(k, command) and not k.get("multiple")]
    remaining_signature = []

    for k in remaining:
        if skip_arg(k, command):
            continue
        plist, dlist, vmap = get_argument(k, None, command, num_multiples=num_multiples)
        mapping[(k["name"], k.get("token", ""))] = (k, plist)
        remaining_signature.extend(plist)
        decorators.extend(dlist)
        meta_mapping.update(vmap)

    if not forced_order:
        remaining_signature = sorted(
            remaining_signature,
            key=lambda s: (
                -1 if s.name in ["identifier", "identifiers"] else remaining_signature.index(s)
            ),
        )
    recommended_signature.extend(remaining_signature)

    if (
        len(recommended_signature) > 1
        and recommended_signature[-2].kind == inspect.Parameter.POSITIONAL_ONLY
    ):
        recommended_signature[-1] = inspect.Parameter(
            recommended_signature[-1].name,
            inspect.Parameter.POSITIONAL_ONLY,
            default=recommended_signature[-1].default,
            annotation=recommended_signature[-1].annotation,
        )

    if forced_order:
        recommended_signature = sorted(
            recommended_signature,
            key=lambda r: (
                forced_order.index(r.name)
                if r.name in forced_order
                else recommended_signature.index(r)
            ),
        )

    mapping = OrderedDict(
        {k: v for k, v in sorted(mapping.items(), key=lambda tup: initial_order.index(tup[0]))}
    )

    return recommended_signature, decorators, mapping, meta_mapping


def generate_method_details(kls, method, module=None, debug=False):
    method_details = {"kls": kls, "command": method}

    if skip_command(method):
        return method_details
    name = MAPPING.get(
        method["name"],
        method["name"].strip().lower().replace(" ", "_").replace("-", "_"),
    )
    if module:
        name = name.replace(MODULES[module].get("prefix", module) + ".", "")
    method_details["name"] = name
    method_details["redis_method"] = method
    method_details["located"] = find_method(kls, name)
    method_details["deprecation_info"] = is_deprecated(method, kls)

    version_introduced = version.parse(method["since"] or DEFAULT_VERSION)

    if version_introduced > MIN_SUPPORTED_VERSION or module:
        method_details["redis_version_introduced"] = version_introduced
    else:
        method_details["redis_version_introduced"] = None
    method_details["summary"] = method["summary"]
    return_summary = ""

    if debug and method["name"] not in SKIP_SPEC:
        recommended_return = read_command_docs(method["name"], method["group"], module=module)

        if recommended_return:
            return_summary = recommended_return[1]
        rec_params, rec_decorators, arg_mapping, meta_mapping = get_command_spec(method)
        seen = set()
        for param in list(rec_params):
            if param.name in seen:
                rec_params.remove(param)
            seen.add(param.name)

        method_details["arg_mapping"] = arg_mapping
        method_details["arg_meta_mapping"] = meta_mapping
        method_details["rec_decorators"] = rec_decorators
        method_details["rec_params"] = rec_params
        try:
            if REDIS_RETURN_OVERRIDES.get(method["name"], None) == recommended_return[0]:
                print(f"{method['name']} doesn't need a return override")
            rec_signature = inspect.Signature(
                [inspect.Parameter("self", inspect.Parameter.POSITIONAL_OR_KEYWORD)] + rec_params,
                return_annotation=(
                    REDIS_RETURN_OVERRIDES.get(method["name"], recommended_return[0])
                    if recommended_return
                    else None
                ),
            )
            method_details["rec_signature"] = rec_signature
        except:
            raise Exception(method["name"], [(k.name, k.kind) for k in rec_params])

        method_details["readonly"] = READONLY_OVERRIDES.get(
            method["name"], "readonly" in method.get("command_flags", [])
        )
        method_details["return_summary"] = return_summary

    return method_details


def generate_compatibility_section(
    kls,
    parent_kls,
    groups,
    debug=False,
):
    env = Environment()
    section_template_str = """
{% for group in groups %}
{% if group in methods_by_group %}
{{group.title()}}
{{len(group)*'^'}}

{% for method in methods_by_group[group]["supported"] %}
{% set command_link=redis_command_link(method['redis_method']['name']) -%}
{% if debug %}
{{ method['redis_method']['name'] }} {% if method["full_match"] -%}[✓]{% endif %}
{% else %}
{{ method['redis_method']['name'] }}
{% endif -%}
{{(len(method['redis_method']['name'])+(4 if debug and method["full_match"] else 0))*"*"}}

{{ method['summary'] }}

- Documentation: {{command_link}}
{% if method["redirect_usage"] and method["redirect_usage"].warn -%}
- Implementation: :meth:`~coredis.{{kls.__name__}}.{{method["located"].__name__}}`

  .. warning:: Using :meth:`~coredis.{{kls.__name__}}.{{method["located"].__name__}}` directly is not recommended. {{method["redirect_usage"].reason}}
{% elif method["redirect_usage"] and not method["redirect_usage"].warn -%}
- .. danger:: :meth:`~coredis.{{kls.__name__}}.{{method["located"].__name__}}` intentionally raises an :exc:`NotImplemented` error. {{method["redirect_usage"].reason}}
{% else -%}
- Implementation: :meth:`~coredis.{{kls.__name__}}.{{method["located"].__name__}}`
{% endif -%}
{% if method["redis_version_introduced"] and method["redis_version_introduced"] > MIN_SUPPORTED_VERSION %}
- New in redis: {{method["redis_version_introduced"]}}
{% endif %}
{% if method["deprecation_info"][0] %}
- Deprecated in redis: {{method["deprecation_info"][0] }}. Use {{method["deprecation_info"][1]}}
{% endif %}
{% if method["version_added"] %}
- {{method["version_added"]}}
{% endif %}
{% if method["version_changed"] %}
- {{method["version_changed"]}}
{% endif %}
{% if b(sanitized(method["command"]["name"]).upper()) in CACHEABLE_COMMANDS %}
- Supports client caching: yes
{% endif -%}
{% if debug %}
- Current Signature {% if method.get("full_match") %} (Full Match) {% else %} ({{method["mismatch_reason"]}}) {% endif %}

  .. code::

     {% for decorator in method["rec_decorators"] -%}
     {{decorator}}
     {% endfor -%}
     {% if not method["full_match"] -%}
     @redis_command(CommandName.{{sanitized(method["command"]["name"]).upper()}}
     {%- if method["redis_version_introduced"] and method["redis_version_introduced"] > MIN_SUPPORTED_VERSION -%}
     , version_introduced="{{method["command"].get("since")}}"
     {%- endif -%}
     {%- if method["deprecation_info"][0] and method["deprecation_info"][0] >= MIN_SUPPORTED_VERSION -%}
     , version_deprecated="{{method["command"].get("deprecated_since")}}"
     {%- endif -%}, group=CommandGroup.{{method["command"]["group"].upper().replace(" ", "_").replace("-", "_")}}
     {%- if len(method["arg_meta_mapping"]) > 0 -%}
     {% set argument_with_version = {} %}
     {%- for name, meta  in method["arg_meta_mapping"].items() -%}
     {%- if meta and meta["version"] and version_parse(meta["version"]) >= MIN_SUPPORTED_VERSION -%}
     {% set _ = argument_with_version.update({name: {"version_introduced": meta["version"]}}) %}
     {%- endif -%}
     {%- endfor -%}
     {% if method["readonly"] %}, readonly=True{% endif -%}
     {% if argument_with_version %}, arguments={{ argument_with_version }}{% endif %}
     {%- endif -%})
     {%- endif -%}
     {% set implementation = method["located"] -%}
     {% set implementation = inspect.getclosurevars(implementation).nonlocals.get("func", implementation) -%}
     {% if method["full_match"] %}
     async def {{method["name"]}}{{render_signature(method["current_signature"])}}:
     {% else %}
     - async def {{method["name"]}}{{render_signature(method["current_signature"], True)}}:
     + async def {{method["name"]}}{{render_signature(method["rec_signature"], True)}}:
        {%- if method["diff_plus"] %}
           + {{ method["diff_plus"] }}
        {%- endif %}
        {%- if method["diff_minus"] %}
           - {{ method["diff_minus"] }}
        {%- endif %}

     {% endif %}
         \"\"\"
         {% for line in (implementation.__doc__ or "").split("\n") -%}
         {{line.lstrip()}}
         {% endfor %}
         {% if method["return_summary"] and not method["located"].__doc__.find(":return:")>=1-%}
         \"\"\"

         \"\"\"
         Recommended docstring:

         {{method["summary"]}}

         {% if method["located"].__doc__.find(":param:") < 0 -%}
         {% for p in list(method["rec_signature"].parameters)[1:] -%}
         {% if p != "key" -%}
         :param {{p}}:
         {%- endif -%}
         {% endfor %}
         {% endif -%}
         {% if len(method["return_summary"]) == 1 -%}
         :return: {{method["return_summary"][0]}}
         {%- else -%}
         :return:
         {% for desc in method["return_summary"] -%}
         {{desc}}
         {%- endfor -%}
         {% endif %}
         {% endif -%}
         \"\"\"
         {% if "execute_command" not in inspect.getclosurevars(implementation).unbound -%}
         {% if len(method["arg_mapping"]) > 0 -%}
         command_arguments: CommandArgList = []
         {{ render_arguments(method["arg_mapping"]) | indent(9) }}

         return await self.execute_command(CommandName.{{sanitized(method["command"]["name"]).upper()}}, *command_arguments)
         {% else -%}

         return await self.execute_command(CommandName.{{sanitized(method["command"]["name"]).upper()}})
         {% endif -%}
         {% endif -%}
{% endif %}
{% endfor %}
{% for method in methods_by_group[group]["missing"] %}
{% set command_link= redis_command_link(method['redis_method']['name']) -%}
{{ method["command"]["name"] }} [X]
{{(len(method["command"]["name"])+4)*"*"}}

{{ method['summary'] }}

- Documentation: {{ command_link }}
{% if debug %}
- Recommended Signature:

  .. code::

     {% for decorator in method["rec_decorators"] %}
     {{decorator}}
     {% endfor -%}
     @versionadded(version="9.9.9")
     @redis_command(CommandName.{{sanitized(method["command"]["name"]).upper()}}
     {%- if method["redis_version_introduced"] and method["redis_version_introduced"] > MIN_SUPPORTED_VERSION -%}
     , version_introduced="{{method["command"].get("since")}}"
     {%- endif -%}, group=CommandGroup.{{method["command"]["group"].upper().replace(" ","_").replace("-","_")}}
     {%- if len(method["arg_mapping"]) > 0 -%}
     {% set argument_with_version = {} %}
     {%- for name, arg  in method["arg_mapping"].items() -%}
     {%- for param in arg[1] -%}
     {%- if arg[0].get("since") and version_parse(arg[0].get("since")) >= MIN_SUPPORTED_VERSION -%}
     {% set _ = argument_with_version.update({param.name: {"version_introduced": arg[0].get("since")}}) %}
     {%- endif -%}
     {%- endfor -%}
     {%- endfor -%}
     {% if method["readonly"] %}, readonly=True{% endif -%}
     {% if argument_with_version %}, arguments={{ argument_with_version }}{%endif%}
     {%- endif -%})
     async def {{method["name"]}}{{render_signature(method["rec_signature"])}}:
         \"\"\"
         {{method["summary"]}}

         {% if "rec_signature" in method %}
         {% for p in list(method["rec_signature"].parameters)[1:] %}
         :param {{p}}:
         {%- endfor %}
         {% endif %}
         {% if len(method["return_summary"]) == 0 %}
         :return: {{method["return_summary"][0]}}
         {% else %}
         :return:
         {% for desc in method["return_summary"] %}
         {{desc}}
         {%- endfor %}
         {% endif %}
         \"\"\"
         {% if len(method["arg_mapping"]) > 0 -%}
         command_arguments = []
         {%- for name, arg  in method["arg_mapping"].items() %}
         # Handle {{name}}
         {{ render_argument(arg[0]) | join('\\n') | indent(9) }}
         {% endfor -%}

         return await self.execute_command(CommandName.{{sanitized(method["command"]["name"]).upper()}}, *command_arguments)
         {% else -%}

        return await self.execute_command(CommandName.{{sanitized(method["command"]["name"]).upper()}}")
        {% endif -%}
{% else %}
- Not Implemented
{% endif %}
{% endfor %}
{% endif %}
{% endfor %}

    """
    env.globals.update(
        MIN_SUPPORTED_VERSION=MIN_SUPPORTED_VERSION,
        MAX_SUPPORTED_VERSION=MAX_SUPPORTED_VERSION,
        CACHEABLE_COMMANDS=CACHEABLE_COMMANDS,
        get_official_commands=get_official_commands,
        inspect=inspect,
        len=len,
        list=list,
        version_parse=version.parse,
        skip_command=skip_command,
        redis_command_link=redis_command_link,
        find_method=find_method,
        kls=kls,
        render_signature=render_signature,
        render_argument=render_argument,
        render_arguments=render_arguments,
        debug=debug,
        sanitized=sanitized,
        getattr=getattr,
        b=b,
    )
    section_template = env.from_string(section_template_str)
    methods_by_group = {}

    for group in groups:
        methods = {"supported": [], "missing": []}
        for method in get_official_commands(group):
            method_details = generate_method_details(kls, method, debug=debug)
            if debug and not method_details.get("rec_signature"):
                continue
            if not debug and skip_command(method):
                continue

            located = method_details.get("located")

            if (
                parent_kls
                and located
                and compare_methods(find_method(parent_kls, sanitized(method["name"])), located)
            ):
                continue
            if located:
                version_added = VERSIONADDED_DOC.findall(located.__doc__)
                version_added = (version_added and version_added[0][0]) or ""
                version_added.strip()

                version_changed = VERSIONCHANGED_DOC.findall(located.__doc__)
                version_changed = (version_changed and version_changed[0][0]) or ""
                method_details["version_changed"] = version_changed
                method_details["version_added"] = version_added

                command_details = getattr(located, "__coredis_command", None)
                if method["name"] not in SKIP_SPEC:
                    cur = inspect.signature(located)
                    current_signature = [k for k in cur.parameters]
                    method_details["current_signature"] = cur
                    if command_details:
                        method_details["redirect_usage"] = command_details.redirect_usage
                    if debug:
                        if (
                            compare_signatures(
                                cur, method_details["rec_signature"], with_return=False
                            )
                            and render_annotation(cur.return_annotation).lower()
                            == render_annotation(
                                method_details["rec_signature"].return_annotation
                            ).lower()
                        ):
                            src = inspect.getsource(located)
                            version_introduced_valid = command_details and str(
                                command_details.version_introduced
                            ) == str(method_details["redis_version_introduced"])
                            version_deprecated_valid = command_details and str(
                                command_details.version_deprecated
                            ) == str(method_details.get("deprecation_info", [None])[0])
                            readonly_valid = (
                                command_details
                                and (CommandFlag.READONLY in command_details.flags)
                                == method_details["readonly"]
                            )
                            arg_version_valid = command_details and len(
                                command_details.arguments
                            ) == len(
                                [
                                    k
                                    for k in method_details["arg_meta_mapping"]
                                    if method_details["arg_meta_mapping"].get(k, {}).get("version")
                                ]
                            )
                            missing_command_flags = []
                            routing_valid = True
                            merging_valid = True
                            if command_details and (hints := method.get("hints", [])):
                                request_policy = [
                                    hint.split("request_policy:")[1]
                                    for hint in hints
                                    if "request_policy" in hint
                                ]
                                response_policy = [
                                    hint.split("response_policy:")[1]
                                    for hint in hints
                                    if "response_policy" in hint
                                ]
                                if request_policy and (route := command_details.cluster.route):
                                    routing_valid = (
                                        ROUTE_MAPPING.get(request_policy[0], "") == route
                                    )
                                    if not routing_valid:
                                        print(
                                            method["name"],
                                            route,
                                            request_policy[0],
                                            ROUTE_MAPPING.get(request_policy[0]),
                                        )
                                if (
                                    response_policy
                                    and command_details.cluster.combine
                                    and (combine := command_details.cluster.combine.response_policy)
                                ):
                                    merging_valid = combine in MERGE_MAPPING.get(
                                        response_policy[0], []
                                    )
                            if command_details and (
                                flags := [
                                    k
                                    for k in method.get("command_flags", [])
                                    if k in [e.value for e in CommandFlag]
                                ]
                            ):
                                if set(flags) != {k.value for k in command_details.flags}:
                                    missing_command_flags = set(flags) - {
                                        k.value for k in command_details.flags
                                    }
                                method_details["usable_flags"] = set(flags)
                            if (
                                src.find("@redis_command") >= 0
                                and src.find(
                                    method["name"]
                                    .strip()
                                    .upper()
                                    .replace(" ", "_")
                                    .replace("-", "_")
                                )
                                >= 0
                                and command_details
                                and (CommandFlag.READONLY in command_details.flags)
                                == method_details["readonly"]
                                and version_introduced_valid
                                and version_deprecated_valid
                                and arg_version_valid
                                and routing_valid
                                and merging_valid
                                and not missing_command_flags
                            ):
                                method_details["full_match"] = True
                            else:
                                method_details["mismatch_reason"] = (
                                    "Command wrapper missing"
                                    if not command_details
                                    else (
                                        f"Incorrect version introduced {command_details.version_introduced} vs {method_details['redis_version_introduced']}"
                                        if not version_introduced_valid
                                        else (
                                            "Incorrect version deprecated"
                                            if not version_deprecated_valid
                                            else (
                                                "Readonly flag mismatch"
                                                if not readonly_valid
                                                else (
                                                    "Argument version mismatch"
                                                    if not arg_version_valid
                                                    else (
                                                        "Routing mismatch"
                                                        if not routing_valid
                                                        else (
                                                            "Response merge mismatch"
                                                            if not merging_valid
                                                            else (
                                                                f"Flags mismatched {missing_command_flags}"
                                                                if missing_command_flags
                                                                else "unknown"
                                                            )
                                                        )
                                                    )
                                                )
                                            )
                                        )
                                    )
                                )
                        elif compare_signatures(
                            cur, method_details["rec_signature"], with_return=False
                        ):
                            method_details["full_match"] = True
                            # recommended_return = read_command_docs(method["name"], method["group"])
                            # method_details["mismatch_reason"] = "Mismatched return type"
                            # if recommended_return:
                            #    inspect.Signature(
                            #        [
                            #            inspect.Parameter(
                            #                "self",
                            #                inspect.Parameter.POSITIONAL_OR_KEYWORD,
                            #            )
                            #        ]
                            #        + method_details["rec_params"],
                            #        return_annotation=recommended_return[0],
                            #    )
                        else:
                            method_details["mismatch_reason"] = "Arg mismatch"
                            diff_minus = [
                                str(k)
                                for k, v in method_details["rec_signature"].parameters.items()
                                if k not in current_signature
                            ]
                            diff_plus = [
                                str(k)
                                for k in current_signature
                                if k not in method_details["rec_signature"].parameters
                            ]
                            method_details["diff_minus"] = diff_minus
                            method_details["diff_plus"] = diff_plus
                methods["supported"].append(method_details)
            elif is_deprecated(method, kls) == [None, None]:
                methods["missing"].append(method_details)
        if methods["supported"] or methods["missing"]:
            methods_by_group[group] = methods
    return section_template.render(groups=groups, methods_by_group=methods_by_group)


@click.group()
@click.option("--debug", default=False, help="Output debug")
@click.pass_context
def code_gen(ctx, debug: bool):
    ctx.ensure_object(dict)
    ctx.obj["DEBUG"] = debug


def expand_flags(spec):
    spec.update(dict.fromkeys(spec.pop("flags", []), True))
    if children := spec.pop("arguments", []):
        spec["arguments"] = [expand_flags(child) for child in children]
    return spec


def command_metadata(commands, docs):
    for name, arity, flags, _, _, _, acl, hints, keys, children in commands:
        doc = docs[name]
        if doc["group"] == "module":
            continue
        yield from command_metadata(children, doc.pop("subcommands", {}))
        arguments = doc.pop("arguments", [])
        doc_flags = doc.pop("doc_flags", [])
        doc.update(
            acl_categories=acl,
            arity=arity,
            key_specs=[expand_flags(key) for key in keys],
            arguments=[expand_flags(arg) for arg in arguments],
            command_flags=flags,
            doc_flags=doc_flags,
            hints=hints,
        )
        yield name.upper().replace("|", " "), {k: v for k, v in doc.items() if v != []}


@code_gen.command()
@click.option("--host", default="localhost", show_default=True)
@click.option("--port", default=6379, show_default=True)
@click.option("--docker", is_flag=True, help="Start redis-basic with Compose using REDIS_VERSION.")
@click.option("--modules", is_flag=True, help="Also download module specs from their repositories.")
def refresh(host: str, port: int, docker: bool, modules: bool):
    """Refresh command metadata from a running Redis server."""
    if docker:
        subprocess.run(["docker", "compose", "up", "-d", "--wait", "redis-basic"], check=True)
    cli = ["redis-cli", "-h", host, "-p", str(port), "--json", "-e"]
    commands = json.loads(subprocess.check_output([*cli, "COMMAND"]))
    docs = json.loads(subprocess.check_output([*cli, "COMMAND", "DOCS"]))
    core = dict(sorted(command_metadata(commands, docs)))
    if not core:
        raise click.ClickException("Redis returned no core commands")
    vectors = {k: v for k, v in get_commands().items() if v["group"] == "vector_set"}
    directory = Path(__file__).parent
    if modules:
        with urlopen(
            "https://raw.githubusercontent.com/redis/redis/HEAD/modules/vector-sets/commands.json",
            timeout=30,
        ) as response:
            vectors = json.load(response)
        for command in vectors.values():
            if command.get("since") == "1.0.0":
                command["since"] = DEFAULT_VERSION
        for repo in {details["repo"] for details in MODULES.values()}:
            slug = repo.removeprefix("https://github.com/").rstrip("/")
            with urlopen(
                f"https://raw.githubusercontent.com/{slug}/HEAD/commands.json", timeout=30
            ) as response:
                data = response.read()
            json.loads(data)
            for module, details in MODULES.items():
                if details["repo"] == repo:
                    (directory / f"{module}.json").write_bytes(data)
    core.update(vectors)
    (directory / "commands.json").write_text(json.dumps(core, indent=4))
    click.echo(f"Refreshed {len(core)} commands from {host}:{port}")


@code_gen.command()
@click.option("--path", default="docs/source/compatibility.rst")
@click.pass_context
def coverage_doc(ctx, path: str):
    output = """
Command compatibility
=====================

This document is generated by parsing the `official redis command documentation <https://redis.io/commands>`_

.. currentmodule:: coredis

"""

    kls = coredis.Redis
    output += generate_compatibility_section(
        kls,
        None,
        STD_GROUPS + ["server", "connection", "cluster"],
        debug=ctx.obj["DEBUG"],
    )
    open(path, "w").write(output)
    print(f"Generated coverage doc at {path}")


@code_gen.command()
@click.option("--path", default="docs/source/handbook/cluster_routing.rst")
@click.pass_context
def cluster_routing_doc(ctx, path: str):

    env = Environment()
    strategies = {}
    section_template_str = """

{% for strategy, groups in mapping.items() %}

====================={{'='*len(strategy)}}
Commands routed to {{strategy}}
====================={{'='*len(strategy)}}

{% for group, commands in groups.items() %}

{{group | title }} commands
{%- for command in commands %}
  :meth:`{{command["class"]}}.{{command["method"].__name__}}`
      The result is {{command["combine"]}}

{%- endfor %}
{% endfor %}
{% endfor %}
    """

    for obj in inspect.getmembers(coredis.commands._routing):
        if isinstance(obj[1], type) and issubclass(
            obj[1], coredis.commands._routing.RoutingStrategy
        ):
            if not inspect.isabstract(obj[1]):
                strategies[obj[1]] = []

    for name, method in inspect.getmembers(coredis.RedisCluster):
        if cmd := getattr(method, "__coredis_command", None):
            if cmd.cluster and cmd.cluster.routing_strategy:
                strategies[cmd.cluster.routing_strategy.__class__].append(
                    {"cmd": cmd, "method": method, "class": "coredis.RedisCluster"}
                )

    for class_name, item in inspect.getmembers(coredis.modules):
        if mod := getattr(item, "MODULE", None):
            for name, method in inspect.getmembers(item):
                if cmd := getattr(method, "__coredis_command", None):
                    if cmd.cluster and cmd.cluster.routing_strategy:
                        strategies[cmd.cluster.routing_strategy.__class__].append(
                            {"cmd": cmd, "method": method, "class": f"coredis.modules.{class_name}"}
                        )

    mapping = {}

    for strategy, commands in strategies.items():
        for command in commands:
            strategy_instance = command["cmd"].cluster.routing_strategy
            desc = mapping.setdefault(strategy_instance.description, {})
            desc.setdefault(command["cmd"].group.name, []).append(
                {
                    "method": command["method"],
                    "combine": strategy_instance.merge_callback.response_policy,
                    "class": command["class"],
                }
            )

    env.globals.update(
        strategies=strategies,
        mapping=mapping,
        len=len,
    )
    section_template = env.from_string(section_template_str)
    output = section_template.render()

    open(path, "w").write(output)
    print(f"Generated cluster routing doc at {path}")


@code_gen.command()
@click.option("--path", default="coredis/tokens.py")
@click.pass_context
def token_enum(ctx, path):
    pure_tokens, prefix_tokens = get_token_mapping()

    env = Environment()
    env.globals.update(sorted=sorted)
    t = env.from_string(
        """from __future__ import annotations

from coredis._enum import CaseAndEncodingInsensitiveEnum

class PureToken(CaseAndEncodingInsensitiveEnum):
    \"\"\"
    Enum for using pure-tokens with the redis api.
    \"\"\"

    {% for token, command_usage in pure_tokens.items() -%}

    #: Used by:
    #:
    {% for c in sorted(command_usage) -%}
    #:  - ``{{c}}``
    {% endfor -%}
    {{ token[0].upper().replace("-", "_").replace("/", "_").replace(":", "_") }} = b"{{token[1]}}"

    {% endfor %}


class PrefixToken(CaseAndEncodingInsensitiveEnum):
    \"\"\"
    Enum for internal use when adding prefixes to arguments
    \"\"\"

    {% for token, command_usage in prefix_tokens.items() -%}

    #: Used by:
    #:
    {% for c in sorted(command_usage) -%}
    #:  - ``{{c}}``
    {% endfor -%}
    {{ token[0].upper().replace("-", "_").replace("/", "_").replace(":", "_") }} = b"{{token[1]}}"

    {% endfor %}
    """
    )

    result = t.render(pure_tokens=pure_tokens, prefix_tokens=prefix_tokens)
    open(path, "w").write(result)
    format_file_in_place(path)
    print(f"Generated token enum at {path}")


@code_gen.command()
@click.option("--path", default="coredis/commands/constants.py")
@click.pass_context
def command_constants(ctx, path):
    commands = get_official_commands(include_skipped=False)
    for module in MODULES:
        commands.update(get_module_commands(module))

    def sort_fn(command):
        return command.get("since") or DEFAULT_VERSION

    env = Environment()
    env.globals.update(sorted=sorted)
    t = env.from_string(
        """\"\"\"
coredis.commands.constants
--------------------------
Constants relating to redis command names and groups
\"\"\"

from __future__ import annotations

import enum

class CommandName(bytes, enum.Enum):
    \"\"\"
    Enum for listing all redis commands
    \"\"\"

    {% for group, commands in commands.items() -%}
    #: Commands for {{group}}
    {% for command in sorted(commands, key=sort_fn) -%}
    {% if not command.get("deprecated_since") -%}
    {% if command.get("since") -%}
    {% if command.get("module") -%}
    {{ command["name"].upper().replace(" ", "_").replace("-", "_").replace(".", "_")}} = b"{{command["name"]}}"  # Since {{command.get("module")}}: {{command["since"]}}
    {% else -%}
    {{ command["name"].upper().replace(" ", "_").replace("-", "_").replace(".", "_")}} = b"{{command["name"]}}"  # Since redis: {{command["since"]}}
    {% endif -%}
    {% else -%}
    {{ command["name"].upper().replace(" ", "_").replace("-", "_").replace(".", "_")}} = b"{{command["name"]}}"
    {% endif -%}
    {% endif -%}
    {% endfor -%}
    {% for command in sorted(commands, key=sort_fn) -%}
    {% if command.get("deprecated_since") -%}
    {% if command.get("module") -%}
    {{ command["name"].upper().replace(" ", "_").replace("-", "_").replace(".", "_")}} = b"{{command["name"]}}"  # Deprecated in {{command.get("module")}}: {{command["deprecated_since"]}}
    {% else -%}
    {{ command["name"].upper().replace(" ", "_").replace("-", "_").replace(".", "_")}} = b"{{command["name"]}}"  # Deprecated in redis: {{command["deprecated_since"]}}
    {% endif -%}
    {% endif -%}
    {% endfor %}
    {% endfor -%}

    #: Oddball command
    DEBUG_OBJECT = b"DEBUG OBJECT"

    #: Sentinel commands
    SENTINEL_CKQUORUM = b"SENTINEL CKQUORUM"
    SENTINEL_CONFIG_GET = b"SENTINEL CONFIG GET"
    SENTINEL_CONFIG_SET = b"SENTINEL CONFIG SET"
    SENTINEL_GET_MASTER_ADDR_BY_NAME = b"SENTINEL GET-MASTER-ADDR-BY-NAME"
    SENTINEL_FAILOVER = b"SENTINEL FAILOVER"
    SENTINEL_FLUSHCONFIG = b"SENTINEL FLUSHCONFIG"
    SENTINEL_INFO_CACHE = b"SENTINEL INFO-CACHE"
    SENTINEL_IS_MASTER_DOWN_BY_ADDR = b"SENTINEL IS-MASTER-DOWN-BY-ADDR"
    SENTINEL_MASTER = b"SENTINEL MASTER"
    SENTINEL_MASTERS = b"SENTINEL MASTERS"
    SENTINEL_MONITOR = b"SENTINEL MONITOR"
    SENTINEL_MYID = b"SENTINEL MYID"
    SENTINEL_PENDING_SCRIPTS = b"SENTINEL PENDING-SCRIPTS"
    SENTINEL_REMOVE = b"SENTINEL REMOVE"
    SENTINEL_SLAVES = b"SENTINEL SLAVES"  # Deprecated
    SENTINEL_REPLICAS = b"SENTINEL REPLICAS"
    SENTINEL_RESET = b"SENTINEL RESET"
    SENTINEL_SENTINELS = b"SENTINEL SENTINELS"
    SENTINEL_SET = b"SENTINEL SET"


class CommandGroup(enum.Enum):
    {% for group in sorted(commands) -%}
    {{ group.upper().replace(" ", "_").replace("-", "_")}} = "{{group.lower()}}"
    {% endfor %}


class NodeFlag(enum.Enum):
    ALL = "all nodes in the cluster"
    PRIMARIES = "all primaries in the cluster"
    REPLICAS = "all replicas in the cluster"
    RANDOM = "a random node in the cluster"
    SLOT_ID = "node(s) based on the slot id(s) in the command arguments"

class CommandFlag(enum.Enum):
    BLOCKING = "blocking"
    SLOW = "slow"
    FAST = "fast"
    READONLY = "readonly"
"""
    )

    result = t.render(commands=commands, sort_fn=sort_fn)
    open(path, "w").write(result)
    format_file_in_place(path)
    print(f"Generated command enum at {path}")


@code_gen.command()
def changes():
    cur_version = version.parse(coredis.__version__.split("+")[0])
    kls = coredis.Redis
    cluster_kls = coredis.RedisCluster
    new_methods = collections.defaultdict(list)
    changed_methods = collections.defaultdict(list)
    new_cluster_methods = collections.defaultdict(list)
    changed_cluster_methods = collections.defaultdict(list)
    for group in STD_GROUPS + ["server", "connection", "cluster"]:
        for cmd in get_official_commands(group):
            name = MAPPING.get(
                cmd["name"],
                cmd["name"].lower().replace(" ", "_").replace("-", "_"),
            )
            method = find_method(kls, name)
            cluster_method = find_method(cluster_kls, name)
            if method:
                vchanged = version_changed_from_doc(method.__doc__)
                vadded = version_added_from_doc(method.__doc__)
                if vadded and vadded > cur_version:
                    new_methods[group].append(method)
                if vchanged and vchanged > cur_version:
                    changed_methods[group].append(method)
            if cluster_method and not compare_methods(method, cluster_method):
                vchanged = version_changed_from_doc(cluster_method.__doc__)
                vadded = version_added_from_doc(cluster_method.__doc__)
                if vadded and vadded > cur_version:
                    new_cluster_methods[group].append(cluster_method)
                if vchanged and vchanged > cur_version:
                    changed_cluster_methods[group].append(cluster_method)

    print("New APIs:")
    print()
    for group, methods in new_methods.items():
        print(f"    * {group.title()}:")
        print()
        for new_method in sorted(methods, key=lambda m: m.__name__):
            print(f"        * ``{kls.__name__}.{new_method.__name__}``")
        for new_method in sorted(new_cluster_methods.get(group, []), key=lambda m: m.__name__):
            print(f"        * ``{cluster_kls.__name__}.{new_method.__name__}``")
        print()
    print()
    print("Changed APIs:")
    print()
    for group, methods in changed_methods.items():
        print(f"    * {group.title()}:")
        print()
        for changed_method in sorted(methods, key=lambda m: m.__name__):
            print(f"        * ``{kls.__name__}.{changed_method.__name__}``")
        for changed_method in sorted(
            changed_cluster_methods.get(group, []), key=lambda m: m.__name__
        ):
            print(f"        * ``{cluster_kls.__name__}.{changed_method.__name__}``")
        print()


PARAMETER_DOCS = {
    "key": "The key name.",
    "cursor": "Cursor returned by the previous call. Use 0 to start.",
    "flag": "Protection flag. Defaults to ``NO-EVICT``.",
    "members": "One or more members.",
    "source": "The source key.",
    "destination": "The destination key.",
}
RETURN_DOCS = {
    "BLESS SET": "``True`` if the flag was newly set.",
    "BLESS CLEAR": "``True`` if the flag was removed.",
    "BLESS GET": "The active protection flags.",
    "BLESS SCAN": "The next cursor and matching keys. A cursor of 0 ends the scan.",
}


def implementation_doc(method):
    name = method["command"]["name"]
    params = method["rec_signature"].parameters
    docs = [f":param {p}: {PARAMETER_DOCS[p]}" for p in params if p in PARAMETER_DOCS]
    if name == "BLESS SCAN":
        docs.append(":param count: Hint for how many keys to examine per call.")
    if name in RETURN_DOCS:
        docs.append(f":return: {RETURN_DOCS[name]}")
    return "\n\n".join(filter(None, (method["summary"], "\n".join(docs))))


def next_minor_version():
    current = version.parse(coredis.__version__)
    return f"{current.major}.{current.minor + 1}.0"


@code_gen.command()
@click.option("--command", "-c", multiple=True)
@click.option("--group", "-g", default=None)
@click.option("--module", "-m", default=None)
@click.option("--expr", "-e", default=None)
@click.option("--debug", default=False, help="Output debug")
@click.option("--version-added", default=next_minor_version, help="Target coredis release.")
@click.pass_context
def implementation(ctx, command, group, module, expr, version_added, debug=False):
    kls = coredis.Redis

    env = Environment(trim_blocks=True, lstrip_blocks=True)
    env.globals.update(
        version_added=str(version.parse(version_added)),
        render_signature=render_signature,
        render_annotation=render_annotation,
        render_request=render_request,
        implementation_doc=implementation_doc,
        module=MODULES[module] if module else None,
        sanitized=sanitized,
    )
    method_template = env.from_string('''
    {% for decorator in method.rec_decorators %}
    {{ decorator }}
    {% endfor %}
    {% if not module %}
    @versionadded(version="{{version_added}}")
    {% endif %}
    @{{ "module_command" if module else "redis_command" }}(CommandName.{{sanitized(method.command.name).upper()}},
    {% if module %}
        module="{{module.module}}",
    {% endif %}
    {% if method.redis_version_introduced %}
        version_introduced="{{method.command.since}}",
    {% endif %}
        group=CommandGroup.{{sanitized(method.command.group, ignore_reserved_words=True).upper()}},
    {% if arguments %}
        arguments={{arguments}},
    {% endif %}
    {% if module and method.readonly %}
        readonly=True,
    {% elif flags %}
        flags={ {{flags|join(", ")}} },
    {% endif %}
    )
    def {{method.name}}{{render_signature(method.rec_signature, True, with_return=False)}} -> CommandRequest[{{render_annotation(method.rec_signature.return_annotation)}}]:
        """
        {{ implementation_doc(method) | indent(8) }}
        """
        {{ render_request(method, module) | indent(8) }}
''')

    if group:
        commands = get_official_commands(group)
    elif module:
        commands = get_module_commands(module)[MODULES[module].get("group", module)]
        if command or expr:
            rex = re.compile(expr) if expr else None
            commands = [
                k for k in commands if (rex.match(k["name"]) if rex else k["name"] in command)
            ]
    else:
        all_commands = get_official_commands()
        commands = []
        for g, group_commands in all_commands.items():
            if expr:
                rex = re.compile(expr)
                commands.extend([k for k in group_commands if rex.match(k["name"])])
            else:
                commands.extend([k for k in group_commands if k["name"] in command])

    methods = []
    for command in commands:
        method_details = generate_method_details(
            kls, command, module=MODULES[module]["module"] if module else None, debug=True
        )
        if method_details.get("rec_signature"):
            arguments = {
                param.name: {"version_introduced": arg["since"]}
                for arg, params in method_details["arg_mapping"].values()
                if arg.get("since")
                and (module or version.parse(arg["since"]) >= MIN_SUPPORTED_VERSION)
                for param in params
            }
            flags = []
            if not module:
                if method_details["readonly"]:
                    flags.append("CommandFlag.READONLY")
                if "blocking" in command.get("command_flags", []):
                    flags.append("CommandFlag.BLOCKING")
            methods.append(
                method_template.render(method=method_details, arguments=arguments, flags=flags)
            )
    if methods:
        formatted = subprocess.check_output(
            ["ruff", "format", "--stdin-filename", "coredis/commands/core.py", "-"],
            input="class Generated:\n" + "\n".join(methods),
            text=True,
        )
        click.echo(formatted.partition("\n")[2], nl=False)


if __name__ == "__main__":
    code_gen()
