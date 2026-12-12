import re

_TAGS = re.compile(r"mdwatch:(\S*)")


def parse_tags(comment: str) -> list[str]:
    m = _TAGS.search(comment)
    return m.group(1).replace(",", " ").split() if m else []


def tag_value(tags: list[str], key: str) -> str:
    prefix = f"{key}="
    for t in tags:
        if t.startswith(prefix):
            return t[len(prefix):]
    return ""


def tag_set(tags: list[str], key: str) -> bool:
    return key in tags


def tags_str(tags: list[str]) -> str:
    return " ".join(tags)
