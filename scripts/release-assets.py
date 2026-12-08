#!/usr/bin/env python3
"""Validate and query the committed release asset declaration (PDR-0010).

Reads config/release/release-assets.json from a verified git commit blob (never
the working tree during ceremony operations) or from a file path for unit tests
and local schema validation.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import subprocess
import sys
from pathlib import Path
from typing import Any

DECLARATION_PATH = "config/release/release-assets.json"
VALID_ROLES = {"package", "manifest", "signature", "public-key", "anchor", "notes"}
VALID_DISPOSITIONS = {"required", "optional"}
VALID_SIGNATURE_SCHEMES = {"openpgp", "minisign", "minisign2"}
VALID_KEY_SCHEMES = {"openpgp", "minisign", "minisign2"}
VALID_ALGORITHMS = {"sha256", "sha512"}


def fail(msg: str) -> None:
    print(f"error: {msg}", file=sys.stderr)
    sys.exit(1)


def read_blob_from_commit(repo_root: Path, commit: str, rel_path: str) -> bytes:
    if not re.fullmatch(r"[0-9a-f]{40}", commit):
        fail(f"commit must be a 40-hex SHA, got {commit!r}")
    ls = subprocess.run(
        [
            "git",
            "--no-replace-objects",
            "-C",
            str(repo_root),
            "ls-tree",
            commit,
            "--",
            rel_path,
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    if ls.returncode != 0 or not ls.stdout.strip():
        fail(f"committed {rel_path} required in commit {commit}")
    mode = ls.stdout.strip().split()[0]
    if mode not in ("100644", "100755"):
        fail(f"committed {rel_path} must be a regular file in commit {commit}")
    cat = subprocess.run(
        [
            "git",
            "--no-replace-objects",
            "-C",
            str(repo_root),
            "cat-file",
            "blob",
            f"{commit}:{rel_path}",
        ],
        capture_output=True,
        check=False,
    )
    if cat.returncode != 0 or not cat.stdout:
        fail(f"could not read {rel_path} blob from commit {commit}")
    return cat.stdout


def load_declaration(
    *, repo_root: Path, commit: str | None, file_path: str | None
) -> tuple[dict[str, Any], bytes]:
    if commit and file_path:
        fail("specify either --commit or --file, not both")
    if commit:
        raw = read_blob_from_commit(repo_root, commit, DECLARATION_PATH)
    elif file_path:
        p = Path(file_path)
        if p.is_symlink() or not p.is_file():
            fail(f"declaration file missing or symlink: {file_path}")
        raw = p.read_bytes()
    else:
        p = repo_root / DECLARATION_PATH
        if p.is_symlink() or not p.is_file():
            fail(f"declaration file missing or symlink: {DECLARATION_PATH}")
        raw = p.read_bytes()
    try:
        doc = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        fail(f"invalid release-assets.json: {exc}")
    if not isinstance(doc, dict):
        fail("release-assets.json root must be an object")
    return doc, raw


def validate_declaration(doc: dict[str, Any]) -> None:
    if doc.get("schema_version") != 1:
        fail("schema_version must be 1")
    if doc.get("format") != "gonimbus-release-assets-v1":
        fail("format must be 'gonimbus-release-assets-v1'")
    repo = doc.get("repository")
    if not isinstance(repo, str) or not re.fullmatch(
        r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repo
    ):
        fail("repository must be owner/repo")
    binary = doc.get("binary_name")
    if not isinstance(binary, str) or not re.fullmatch(r"[a-z0-9][a-z0-9-]*", binary):
        fail("binary_name must be a non-empty lowercase slug")

    pattern = doc.get("canonical_tag_pattern")
    if not isinstance(pattern, str) or not pattern:
        fail("canonical_tag_pattern must be a non-empty regex string")
    try:
        re.compile(pattern)
    except re.error as exc:
        fail(f"canonical_tag_pattern is not a valid regex: {exc}")

    companion_tags = doc.get("companion_tags")
    if not isinstance(companion_tags, list) or not all(
        isinstance(t, str) for t in companion_tags
    ):
        fail("companion_tags must be a list of strings")

    intent = doc.get("default_publish_intent")
    if (
        not isinstance(intent, dict)
        or not isinstance(intent.get("prerelease"), bool)
        or not isinstance(intent.get("latest"), bool)
    ):
        fail("default_publish_intent must specify boolean prerelease and latest")
    if intent["prerelease"] and intent["latest"]:
        fail("default_publish_intent cannot set both prerelease and latest true")

    src_archives = doc.get("source_archives")
    if (
        not isinstance(src_archives, dict)
        or src_archives.get("verified") is not False
        or not isinstance(src_archives.get("note"), str)
        or not src_archives["note"].strip()
    ):
        fail("source_archives must declare verified: false and a non-empty note")

    registries = doc.get("registries")
    if not isinstance(registries, list) or not registries:
        fail("registries must be a non-empty list")
    for idx, reg in enumerate(registries):
        if (
            not isinstance(reg, dict)
            or not isinstance(reg.get("name"), str)
            or not reg["name"].strip()
            or not isinstance(reg.get("surface"), str)
            or not reg["surface"].strip()
            or not isinstance(reg.get("order"), int)
            or reg["order"] < 1
        ):
            fail(f"registries[{idx}] is invalid")

    assets = doc.get("assets")
    if not isinstance(assets, list) or not assets:
        fail("assets must be a non-empty list")

    seen_names: set[str] = set()
    manifest_names: set[str] = set()
    packages: list[dict[str, Any]] = []
    signatures: list[dict[str, Any]] = []

    for idx, asset in enumerate(assets):
        if not isinstance(asset, dict):
            fail(f"assets[{idx}] must be an object")
        name = asset.get("name")
        if not isinstance(name, str) or not name.strip() or "/" in name or "\\" in name:
            fail(f"assets[{idx}].name is invalid: {name!r}")
        if name in seen_names:
            fail(f"duplicate asset declaration: {name}")
        seen_names.add(name)

        role = asset.get("role")
        if role not in VALID_ROLES:
            fail(f"assets[{idx}].role invalid: {role!r}")
        disp = asset.get("disposition")
        if disp not in VALID_DISPOSITIONS:
            fail(f"assets[{idx}].disposition invalid: {disp!r}")
        mult = asset.get("multiplicity")
        if not isinstance(mult, int) or mult != 1:
            fail(f"assets[{idx}].multiplicity must be 1")

        if role == "package":
            manifests = asset.get("manifests")
            if (
                not isinstance(manifests, list)
                or not manifests
                or not all(isinstance(m, str) for m in manifests)
            ):
                fail(f"package {name} must declare non-empty manifests list")
            packages.append(asset)
        elif role == "manifest":
            if asset.get("algorithm") not in VALID_ALGORITHMS:
                fail(
                    f"manifest {name} must declare algorithm in {sorted(VALID_ALGORITHMS)}"
                )
            manifest_names.add(name)
        elif role == "signature":
            if asset.get("scheme") not in VALID_SIGNATURE_SCHEMES:
                fail(
                    f"signature {name} has unsupported scheme: {asset.get('scheme')!r}"
                )
            covers = asset.get("covers")
            if not isinstance(covers, str) or not covers:
                fail(f"signature {name} must declare covers")
            signatures.append(asset)
        elif role == "public-key":
            if asset.get("scheme") not in VALID_KEY_SCHEMES:
                fail(
                    f"public-key {name} has unsupported scheme: {asset.get('scheme')!r}"
                )
            repo_path = asset.get("repo_path")
            if (
                not isinstance(repo_path, str)
                or not repo_path.strip()
                or repo_path.startswith("/")
            ):
                fail(f"public-key {name} must declare a relative repo_path")
        elif role in ("anchor", "notes"):
            repo_path = asset.get("repo_path")
            if (
                not isinstance(repo_path, str)
                or not repo_path.strip()
                or repo_path.startswith("/")
            ):
                fail(f"{role} {name} must declare a relative repo_path")

    if not packages:
        fail("declaration must include at least one package asset")
    if not manifest_names:
        fail("declaration must include at least one manifest asset")
    if not signatures:
        fail("declaration must include at least one signature asset")

    for pkg in packages:
        for m in pkg["manifests"]:
            if m not in manifest_names:
                fail(f"package {pkg['name']} references undeclared manifest {m}")

    for sig in signatures:
        if sig["covers"] not in manifest_names:
            fail(f"signature {sig['name']} covers undeclared manifest {sig['covers']}")


def expand_tag(template: str, tag: str | None) -> str:
    if "{tag}" in template:
        if not tag:
            fail(f"template {template!r} requires --tag")
        return template.replace("{tag}", tag)
    return template


def cmd_validate(args: argparse.Namespace) -> None:
    repo_root = Path(args.repo_root).resolve()
    doc, raw = load_declaration(
        repo_root=repo_root, commit=args.commit, file_path=args.file
    )
    validate_declaration(doc)
    if args.tag:
        if not re.fullmatch(doc["canonical_tag_pattern"], args.tag):
            fail(f"tag {args.tag!r} does not match canonical_tag_pattern")
    if args.print_sha256:
        print(hashlib.sha256(raw).hexdigest())
    else:
        print(f"[ok] release-assets declaration valid ({len(doc['assets'])} assets)")


def cmd_list(args: argparse.Namespace) -> None:
    repo_root = Path(args.repo_root).resolve()
    doc, _ = load_declaration(
        repo_root=repo_root, commit=args.commit, file_path=args.file
    )
    validate_declaration(doc)
    tag = args.tag
    if tag and not re.fullmatch(doc["canonical_tag_pattern"], tag):
        fail(f"tag {tag!r} does not match canonical_tag_pattern")

    assets = doc["assets"]
    group = args.group
    out: list[str] = []
    for asset in assets:
        if asset["disposition"] != "required" and not args.include_optional:
            continue
        role = asset["role"]
        name = expand_tag(asset["name"], tag)
        if group == "all":
            out.append(name)
        elif group == "packages" and role == "package":
            out.append(name)
        elif group == "manifests" and role == "manifest":
            out.append(name)
        elif group == "draft" and role in ("package", "manifest"):
            out.append(name)
        elif group == "provenance" and role != "package":
            out.append(name)
        elif group == "signatures" and role == "signature":
            out.append(f"{asset['scheme']}:{asset['covers']}:{name}")
        elif group == "repo-pairs" and "repo_path" in asset:
            repo_path = expand_tag(asset["repo_path"], tag)
            out.append(f"{repo_path}:{name}")
    for line in out:
        print(line)


def cmd_field(args: argparse.Namespace) -> None:
    repo_root = Path(args.repo_root).resolve()
    doc, raw = load_declaration(
        repo_root=repo_root, commit=args.commit, file_path=args.file
    )
    validate_declaration(doc)
    if args.name == "sha256":
        print(hashlib.sha256(raw).hexdigest())
    elif args.name == "repository":
        print(doc["repository"])
    elif args.name == "binary_name":
        print(doc["binary_name"])
    else:
        fail(f"unknown field: {args.name}")


def main() -> None:
    default_root = Path(__file__).resolve().parent.parent
    parser = argparse.ArgumentParser(description="Validate/query release-assets.json")
    parser.add_argument("--repo-root", default=str(default_root))
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_val = sub.add_parser("validate")
    p_val.add_argument("--commit")
    p_val.add_argument("--file")
    p_val.add_argument("--tag")
    p_val.add_argument("--print-sha256", action="store_true")
    p_val.set_defaults(func=cmd_validate)

    p_list = sub.add_parser("list")
    p_list.add_argument("--commit")
    p_list.add_argument("--file")
    p_list.add_argument("--tag")
    p_list.add_argument(
        "--group",
        required=True,
        choices=[
            "all",
            "packages",
            "manifests",
            "draft",
            "provenance",
            "signatures",
            "repo-pairs",
        ],
    )
    p_list.add_argument("--include-optional", action="store_true")
    p_list.set_defaults(func=cmd_list)

    p_field = sub.add_parser("field")
    p_field.add_argument("--commit")
    p_field.add_argument("--file")
    p_field.add_argument(
        "--name", required=True, choices=["sha256", "repository", "binary_name"]
    )
    p_field.set_defaults(func=cmd_field)

    args = parser.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
