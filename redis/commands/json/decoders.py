import copy
import re

from ..helpers import nativestr

_FLOAT_RE = re.compile(r"^\d+\.\d+$")
_INT_RE = re.compile(r"^\d+$")


def bulk_of_jsons(d):
    """Replace serialized JSON values with objects in a
    bulk array response (list).
    """

    def _f(b):
        for index, item in enumerate(b):
            if item is not None:
                b[index] = d(item)
        return b

    return _f


def decode_dict_keys(obj):
    """Decode the keys of the given dictionary with utf-8."""
    if type(obj) is dict:
        for k in obj:
            if isinstance(k, bytes):
                if all(isinstance(key, bytes) for key in obj):
                    return {key.decode("utf-8"): val for key, val in obj.items()}
                newobj = obj.copy()
                for key in obj:
                    if isinstance(key, bytes):
                        newobj[key.decode("utf-8")] = newobj[key]
                        newobj.pop(key)
                return newobj
        return obj.copy()

    newobj = copy.copy(obj)
    for k in obj.keys():
        if isinstance(k, bytes):
            newobj[k.decode("utf-8")] = newobj[k]
            newobj.pop(k)
    return newobj


def unstring(obj):
    """
    Attempt to parse string to native integer formats.
    One can't simply call int/float in a try/catch because there is a
    semantic difference between (for example) 15.0 and 15.
    """
    if isinstance(obj, str):
        if not obj:
            return obj
        first = obj[0]
        if "0" <= first <= "9":
            if obj.isascii():
                if "." not in obj:
                    if obj.isdigit():
                        return int(obj)
                    if obj[-1] == "\n" and obj[:-1].isdigit():
                        return int(obj[:-1])
                    return obj
                candidate = obj[:-1] if obj[-1] == "\n" else obj
                if candidate[-1] != "." and candidate.replace(".", "", 1).isdigit():
                    return float(candidate)
                return obj
        elif first < "\x80":
            return obj

    # The "." must be escaped: as a regex metacharacter it matches *any*
    # character, so the unescaped pattern also matched things like "1a5" or
    # "1 5" and then handed the whole match to float(), raising ValueError
    # instead of falling through to the best-effort "return obj" below.
    match = _FLOAT_RE.match(obj)
    if match is not None:
        return float(match.group(0))

    match = _INT_RE.match(obj)
    if match is not None:
        return int(match.group(0))
    return obj


def decode_list(b):
    """
    Given a non-deserializable object, make a best effort to
    return a useful set of results.
    """
    if isinstance(b, list):
        return [
            None
            if (r := obj.decode("utf-8", "replace") if isinstance(obj, bytes) else obj)
            == "null"
            else r
            for obj in b
        ]
    elif isinstance(b, bytes):
        return unstring(nativestr(b))
    elif isinstance(b, str):
        return unstring(b)
    return b
